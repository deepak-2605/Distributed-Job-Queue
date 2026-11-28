// Command loadgen enqueues N jobs for one run and records every job id the
// server acknowledged in Postgres (the "expected" table). Those ids are the
// promise the verifier checks: each must end up with exactly one effect.
//
// Each job carries an idempotency key "<run>:<n>", so when an Enqueue call
// fails (say the server restarted mid-call) loadgen retries it safely: if
// the first call did create the job, the retry returns the same id instead
// of creating a duplicate.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"

	"google.golang.org/grpc/status"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/client"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/ledger"
)

func main() {
	addr := flag.String("addr", envOr("JQ_ADDR", "localhost:7070"), "server address")
	run := flag.String("run", "run-"+time.Now().Format("20060102-150405"), "run name: tags the jobs and the ledger rows")
	queue := flag.String("queue", "", "queue to enqueue to; default the run name")
	count := flag.Int64("count", 100_000, "jobs to enqueue")
	conc := flag.Int("concurrency", 32, "parallel enqueue calls")
	rate := flag.Int("rate", 0, "jobs per second; 0 means as fast as possible")
	maxAttempts := flag.Int("max-attempts", 20, "per-job attempt limit")
	dbURL := flag.String("db", envOr("DATABASE_URL", "postgres://jq:jq@localhost:5432/jq?sslmode=disable"), "Postgres URL")
	runFile := flag.String("run-file", ".run/last-run", "where to write the run name for verify")
	flag.Parse()
	if *queue == "" {
		*queue = *run
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := ledger.Connect(ctx, *dbURL, int32(*conc/4+2))
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	conn, err := client.Dial(*addr)
	if err != nil {
		log.Error("dial", "err", err)
		os.Exit(1)
	}
	defer func() { _ = conn.Close() }()
	c := jqv1.NewJobQueueServiceClient(conn)

	if err := os.MkdirAll(filepath.Dir(*runFile), 0o755); err == nil {
		_ = os.WriteFile(*runFile, []byte(*run+"\n"), 0o644)
	}
	log.Info("loadgen starting", "run", *run, "jobs", *count)

	// Acknowledged ids go to Postgres in batches of 2,000 via COPY.
	ids := make(chan string, 10_000)
	var flushErr error
	flushed := make(chan struct{})
	go func() {
		defer close(flushed)
		batch := make([]string, 0, 2000)
		flush := func() {
			if len(batch) > 0 && flushErr == nil {
				flushErr = ledger.AddExpected(context.Background(), pool, *run, batch)
				batch = batch[:0]
			}
		}
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case id, ok := <-ids:
				if !ok {
					flush()
					return
				}
				if batch = append(batch, id); len(batch) == cap(batch) {
					flush()
				}
			case <-t.C:
				flush()
			}
		}
	}()

	// With -rate, enqueue at a steady pace (for latency measurements)
	// instead of as fast as possible.
	var tokens <-chan time.Time
	if *rate > 0 {
		t := time.NewTicker(time.Second / time.Duration(*rate))
		defer t.Stop()
		tokens = t.C
	}

	var next, done, retries atomic.Int64
	var failed atomic.Bool
	var wg sync.WaitGroup
	start := time.Now()
	for range *conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil && !failed.Load() {
				if tokens != nil {
					select {
					case <-tokens:
					case <-ctx.Done():
						return
					}
				}
				n := next.Add(1)
				if n > *count {
					return
				}
				payload, _ := json.Marshal(map[string]any{"run": *run, "n": n})
				req := &jqv1.EnqueueRequest{
					Queue: *queue, Payload: payload, MaxAttempts: int32(*maxAttempts),
					IdempotencyKey: fmt.Sprintf("%s:%d", *run, n),
				}
				id, r, err := enqueueWithRetry(ctx, c, req)
				retries.Add(int64(r))
				if err != nil {
					log.Error("enqueue failed after retries", "n", n, "err", err)
					failed.Store(true)
					return
				}
				ids <- id
				if d := done.Add(1); d%100_000 == 0 {
					log.Info("progress", "enqueued", d)
				}
			}
		}()
	}
	wg.Wait()
	close(ids)
	<-flushed

	el := time.Since(start)
	log.Info("loadgen done", "run", *run, "enqueued", done.Load(), "retries", retries.Load(),
		"seconds", el.Round(time.Millisecond).Seconds(), "jobs_per_s", int(float64(done.Load())/el.Seconds()))
	if flushErr != nil {
		log.Error("recording expected ids", "err", flushErr)
		os.Exit(1)
	}
	if failed.Load() || done.Load() != *count {
		os.Exit(1)
	}
}

// enqueueWithRetry retries transient failures with backoff. The idempotency
// key makes the retries safe.
func enqueueWithRetry(ctx context.Context, c jqv1.JobQueueServiceClient, req *jqv1.EnqueueRequest) (string, int, error) {
	wait := 100 * time.Millisecond
	for attempt := 0; ; attempt++ {
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		r, err := c.Enqueue(rctx, req)
		cancel()
		if err == nil {
			return r.JobId, attempt, nil
		}
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted:
		default:
			return "", attempt, err // not retryable
		}
		if attempt >= 20 || ctx.Err() != nil {
			return "", attempt, err
		}
		time.Sleep(wait)
		wait = min(wait*2, 3*time.Second)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
