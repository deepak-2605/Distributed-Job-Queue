// Command verify checks one run: every job id the server acknowledged must
// have exactly one effect in Postgres, nothing extra, and the queue must be
// drained. It reads the ledger directly, so the queue never grades itself.
//
// It exits 0 on PASS and 1 on FAIL.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/client"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/ledger"
)

func main() {
	addr := flag.String("addr", envOr("JQ_ADDR", "localhost:7070"), "server address")
	run := flag.String("run", "", "run to verify; default the one in -run-file")
	queue := flag.String("queue", "", "queue the run used; default the run name")
	runFile := flag.String("run-file", ".run/last-run", "file loadgen wrote the run name to")
	dbURL := flag.String("db", envOr("DATABASE_URL", "postgres://jq:jq@localhost:5432/jq?sslmode=disable"), "Postgres URL")
	wait := flag.Duration("wait", 5*time.Minute, "how long to wait for the queue to drain")
	flag.Parse()

	if *run == "" {
		b, err := os.ReadFile(*runFile)
		if err != nil {
			fail("no -run given and %s unreadable: %v", *runFile, err)
		}
		*run = strings.TrimSpace(string(b))
	}
	if *queue == "" {
		*queue = *run
	}
	ctx := context.Background()

	conn, err := client.Dial(*addr)
	if err != nil {
		fail("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	c := jqv1.NewJobQueueServiceClient(conn)

	// Wait for the queue to drain: nothing ready, delayed or in flight.
	var st *jqv1.QueueStatsResponse
	deadline := time.Now().Add(*wait)
	for {
		st, err = c.QueueStats(ctx, &jqv1.QueueStatsRequest{Queue: *queue})
		if err != nil {
			fail("queue stats: %v", err)
		}
		pending := st.ReadyHigh + st.ReadyNormal + st.ReadyLow + st.Delayed + st.Inflight
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			fmt.Printf("queue not drained after %v: %d still pending\n", *wait, pending)
			break
		}
		time.Sleep(time.Second)
	}

	pool, err := ledger.Connect(ctx, *dbURL, 2)
	if err != nil {
		fail("postgres: %v", err)
	}
	defer pool.Close()
	r, err := ledger.Check(ctx, pool, *run)
	if err != nil {
		fail("check: %v", err)
	}

	pending := st.ReadyHigh + st.ReadyNormal + st.ReadyLow + st.Delayed + st.Inflight
	fmt.Printf("run %s\n\n", *run)
	fmt.Printf("  promised (acked enqueues)   %d\n", r.Expected)
	fmt.Printf("  effects applied             %d\n", r.Effects)
	fmt.Printf("  missing (lost jobs)         %d\n", r.Missing)
	fmt.Printf("  extra (never promised)      %d\n", r.Extra)
	fmt.Printf("  duplicate effects           0 (primary key on job id)\n")
	fmt.Printf("  runs of jobs (attempts)     %d\n", r.Attempts)
	fmt.Printf("  jobs delivered more than once, deduplicated  %d (max %d runs of one job)\n", r.Redelivered, r.MaxAttempts)
	fmt.Printf("  queue: pending %d, dead %d, retried %d, stale acks rejected %d\n\n",
		pending, st.Dead, st.RetriedTotal, st.StaleRejectedTotal)

	var problems []string
	if r.Expected == 0 {
		problems = append(problems, "no jobs were promised for this run")
	}
	if r.Missing != 0 {
		problems = append(problems, fmt.Sprintf("%d jobs lost", r.Missing))
		ids, _ := ledger.MissingIDs(ctx, pool, *run, 10)
		for _, id := range ids {
			if j, err := c.GetJob(ctx, &jqv1.GetJobRequest{Queue: *queue, JobId: id}); err == nil {
				fmt.Printf("  missing %s: state %s, attempts %d, last error %q\n", id, j.Job.State, j.Job.Attempts, j.Job.LastError)
			} else {
				fmt.Printf("  missing %s: %v\n", id, err)
			}
		}
	}
	if r.Extra != 0 {
		problems = append(problems, fmt.Sprintf("%d effects for jobs never promised", r.Extra))
	}
	if r.Effects != r.Expected-r.Missing+r.Extra {
		problems = append(problems, "effect count inconsistent")
	}
	if pending != 0 {
		problems = append(problems, fmt.Sprintf("%d jobs still pending", pending))
	}
	if st.Dead != 0 {
		problems = append(problems, fmt.Sprintf("%d jobs dead", st.Dead))
	}

	if len(problems) > 0 {
		fmt.Println("FAIL: " + strings.Join(problems, "; "))
		os.Exit(1)
	}
	fmt.Printf("PASS: %d jobs, 0 lost, 0 duplicate effects\n", r.Expected)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "verify: "+format+"\n", args...)
	os.Exit(1)
}
