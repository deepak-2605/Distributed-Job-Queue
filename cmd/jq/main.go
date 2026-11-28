// Command jq is a small CLI for the job queue.
//
//	jq enqueue  [-count N] [-priority high|normal|low] [-delay 5s] ...
//	jq work     [-concurrency 16] [-batch 10] [-fail-rate 0.1] [-idle-exit 5s]
//	jq stats
//	jq get <job-id>
//	jq requeue-dead [job-id ...]
//
// `work` is a simple worker loop for exercising the queue (week 1). The real
// worker library with heartbeats and graceful shutdown comes in week 2.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/client"
)

const usage = `usage: jq [-addr host:port] [-queue name] <command> [flags]

commands:
  enqueue       add jobs
  work          lease and ack jobs until idle (a test worker)
  stats         show queue counts
  get ID        show one job
  requeue-dead  move dead jobs back (all, or the given ids)
  health        exit 0 if the server reports SERVING (container health checks)
`

func main() {
	addr := flag.String("addr", envOr("JQ_ADDR", "localhost:7070"), "server address")
	queue := flag.String("queue", "default", "queue name")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage); flag.PrintDefaults() }
	flag.Parse()
	if flag.NArg() < 1 {
		flag.Usage()
		os.Exit(2)
	}

	conn, err := client.Dial(*addr)
	if err != nil {
		fail(err)
	}
	defer func() { _ = conn.Close() }()
	c := jqv1.NewJobQueueServiceClient(conn)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmd, args := flag.Arg(0), flag.Args()[1:]
	switch cmd {
	case "enqueue":
		err = enqueue(ctx, c, *queue, args)
	case "work":
		err = work(ctx, c, *queue, args)
	case "health":
		hctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		var r *healthpb.HealthCheckResponse
		if r, err = healthpb.NewHealthClient(conn).Check(hctx, &healthpb.HealthCheckRequest{}); err == nil && r.Status != healthpb.HealthCheckResponse_SERVING {
			err = fmt.Errorf("server is %s", r.Status)
		}
	case "stats":
		err = stats(ctx, c, *queue)
	case "get":
		if len(args) != 1 {
			fail(errors.New("usage: jq get JOB_ID"))
		}
		var r *jqv1.GetJobResponse
		if r, err = c.GetJob(ctx, &jqv1.GetJobRequest{Queue: *queue, JobId: args[0]}); err == nil {
			fmt.Println(protojson.Format(r.Job))
		}
	case "requeue-dead":
		var r *jqv1.RequeueDeadResponse
		if r, err = c.RequeueDead(ctx, &jqv1.RequeueDeadRequest{Queue: *queue, JobIds: args}); err == nil {
			fmt.Printf("requeued %d\n", r.Requeued)
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fail(err)
	}
}

func enqueue(ctx context.Context, c jqv1.JobQueueServiceClient, queue string, args []string) error {
	fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
	count := fs.Int("count", 1, "number of jobs")
	payloadBytes := fs.Int("payload-bytes", 64, "payload size")
	prio := fs.String("priority", "normal", "high, normal or low")
	delay := fs.Duration("delay", 0, "run no earlier than now + delay")
	maxAttempts := fs.Int("max-attempts", 0, "0 means the server default")
	idem := fs.String("idempotency-key", "", "dedupe key (only with -count 1)")
	conc := fs.Int("concurrency", 32, "parallel enqueue calls")
	_ = fs.Parse(args)

	p, ok := map[string]jqv1.Priority{"high": jqv1.Priority_PRIORITY_HIGH, "normal": jqv1.Priority_PRIORITY_NORMAL, "low": jqv1.Priority_PRIORITY_LOW}[*prio]
	if !ok {
		return fmt.Errorf("unknown priority %q", *prio)
	}
	if *idem != "" && *count != 1 {
		return errors.New("-idempotency-key needs -count 1")
	}
	payload := []byte(strings.Repeat("x", *payloadBytes))

	var next, done atomic.Int64
	var firstErr error
	var once sync.Once
	var wg sync.WaitGroup
	start := time.Now()
	for range *conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= int64(*count) && ctx.Err() == nil {
				r, err := c.Enqueue(ctx, &jqv1.EnqueueRequest{
					Queue: queue, Payload: payload, Priority: p, Delay: durationpb.New(*delay),
					MaxAttempts: int32(*maxAttempts), IdempotencyKey: *idem,
				})
				if err != nil {
					once.Do(func() { firstErr = err })
					return
				}
				if *count == 1 {
					switch {
					case *idem == "":
						fmt.Printf("job %s\n", r.JobId)
					case r.Duplicate:
						fmt.Printf("job %s (already created earlier with key %q)\n", r.JobId, *idem)
					default:
						fmt.Printf("job %s (new, key %q)\n", r.JobId, *idem)
					}
				}
				if n := done.Add(1); n%50_000 == 0 {
					fmt.Printf("enqueued %d\n", n)
				}
			}
		}()
	}
	wg.Wait()
	el := time.Since(start)
	fmt.Printf("enqueued %d jobs in %s (%.0f jobs/s)\n", done.Load(), el.Round(time.Millisecond), float64(done.Load())/el.Seconds())
	return firstErr
}

func work(ctx context.Context, c jqv1.JobQueueServiceClient, queue string, args []string) error {
	fs := flag.NewFlagSet("work", flag.ExitOnError)
	conc := fs.Int("concurrency", 16, "parallel lease loops")
	batch := fs.Int("batch", 10, "jobs per lease call")
	vis := fs.Duration("visibility", 30*time.Second, "lease visibility timeout")
	wait := fs.Duration("wait", 2*time.Second, "long-poll wait per lease call")
	failRate := fs.Float64("fail-rate", 0, "fraction of jobs to nack, to exercise retries")
	idleExit := fs.Duration("idle-exit", 5*time.Second, "exit after this long with no jobs; 0 runs forever")
	workTime := fs.Duration("work-time", 0, "simulated time spent on each job")
	_ = fs.Parse(args)

	host, _ := os.Hostname()
	var acked, nacked, stale atomic.Int64
	var lastWork atomic.Int64
	lastWork.Store(time.Now().UnixNano())
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if *idleExit > 0 {
		go func() {
			t := time.NewTicker(200 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					if time.Since(time.Unix(0, lastWork.Load())) > *idleExit {
						cancel()
						return
					}
				}
			}
		}()
	}

	var firstErr error
	var once sync.Once
	var wg sync.WaitGroup
	start := time.Now()
	for i := range *conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker := fmt.Sprintf("%s-%d-%d", host, os.Getpid(), i)
			for ctx.Err() == nil {
				r, err := c.Lease(ctx, &jqv1.LeaseRequest{
					Queue: queue, WorkerId: worker, MaxJobs: int32(*batch),
					Wait: durationpb.New(*wait), VisibilityTimeout: durationpb.New(*vis),
				})
				if err != nil {
					if ctx.Err() == nil {
						once.Do(func() { firstErr = err })
						cancel()
					}
					return
				}
				for _, lj := range r.Jobs {
					lastWork.Store(time.Now().UnixNano())
					if *workTime > 0 {
						time.Sleep(*workTime)
					}
					if rand.Float64() < *failRate {
						_, err = c.Nack(ctx, &jqv1.NackRequest{Queue: queue, JobId: lj.Job.Id, LeaseToken: lj.LeaseToken, Error: "simulated failure"})
						if err == nil {
							nacked.Add(1)
						}
					} else {
						_, err = c.Ack(ctx, &jqv1.AckRequest{Queue: queue, JobId: lj.Job.Id, LeaseToken: lj.LeaseToken})
						if err == nil {
							if n := acked.Add(1); n%50_000 == 0 {
								fmt.Printf("acked %d\n", n)
							}
						}
					}
					if err != nil && ctx.Err() == nil {
						stale.Add(1) // stale token: the lease expired and the job moved on
					}
				}
			}
		}()
	}
	wg.Wait()

	el := time.Since(start)
	if *idleExit > 0 {
		el -= *idleExit // don't count the idle tail in the rate
	}
	fmt.Printf("acked %d, nacked %d, rejected %d in %s (%.0f acks/s)\n",
		acked.Load(), nacked.Load(), stale.Load(), el.Round(time.Millisecond), float64(acked.Load())/el.Seconds())
	return firstErr
}

func stats(ctx context.Context, c jqv1.JobQueueServiceClient, queue string) error {
	s, err := c.QueueStats(ctx, &jqv1.QueueStatsRequest{Queue: queue})
	if err != nil {
		return err
	}
	fmt.Printf("queue %s\n", queue)
	fmt.Printf("  ready      high %d, normal %d, low %d\n", s.ReadyHigh, s.ReadyNormal, s.ReadyLow)
	fmt.Printf("  delayed    %d\n  inflight   %d\n  dead       %d\n", s.Delayed, s.Inflight, s.Dead)
	fmt.Printf("  done       %d (total)\n  retried    %d (total)\n  stale      %d (rejected, total)\n",
		s.DoneTotal, s.RetriedTotal, s.StaleRejectedTotal)
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "jq:", err)
	os.Exit(1)
}
