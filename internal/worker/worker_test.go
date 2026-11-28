package worker

// These run a real server (in-memory gRPC listener) on a real Redis, with
// the reaper running fast so lease expiry shows up within the test.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/api"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/backoff"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/store"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func setup(t *testing.T) (jqv1.JobQueueServiceClient, string) {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set; run `make up` and `make test`")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 13}) // own DB: other packages' test reapers and a running server (DB 0) sweep every queue in theirs
	queue := "t_worker_" + uuid.NewString()[:8]
	st := store.New(rdb, store.Config{Backoff: backoff.Policy{Base: 20 * time.Millisecond, Cap: 40 * time.Millisecond}})

	ctx, cancel := context.WithCancel(context.Background())
	go api.Reaper(ctx, st, 50*time.Millisecond, quiet)

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	jqv1.RegisterJobQueueServiceServer(gs, api.New(st, quiet))
	go func() { _ = gs.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = conn.Close()
		gs.Stop()
		c := context.Background()
		for key := range rdb.Scan(c, 0, "jq:{"+queue+"}:*", 1000).Iterator().Vals(c) {
			rdb.Del(c, key)
		}
		rdb.SRem(c, "jq:queues", queue)
		_ = rdb.Close()
	})
	return jqv1.NewJobQueueServiceClient(conn), queue
}

func enqueueN(t *testing.T, c jqv1.JobQueueServiceClient, q string, n int, payload func(i int) string) {
	t.Helper()
	for i := range n {
		if _, err := c.Enqueue(context.Background(), &jqv1.EnqueueRequest{
			Queue: q, Payload: []byte(payload(i)), MaxAttempts: 3,
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func stats(t *testing.T, c jqv1.JobQueueServiceClient, q string) *jqv1.QueueStatsResponse {
	t.Helper()
	s, err := c.QueueStats(context.Background(), &jqv1.QueueStatsRequest{Queue: q})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// runUntil runs the worker until cond holds or 10 s pass, then shuts it down.
func runUntil(t *testing.T, w *Worker, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("condition not met in 10 s; worker stats %+v", w.Stats())
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Success acks; an error nacks and the job retries until max attempts.
func TestAcksAndNacks(t *testing.T) {
	c, q := setup(t)
	enqueueN(t, c, q, 20, func(i int) string {
		if i%5 == 0 {
			return "fail"
		}
		return "ok"
	})
	w := New(c, Config{Queue: q, Concurrency: 4, Wait: 200 * time.Millisecond, Log: quiet},
		func(_ context.Context, j *jqv1.Job) error {
			if string(j.Payload) == "fail" {
				return errors.New("boom")
			}
			return nil
		})

	runUntil(t, w, func() bool { s := stats(t, c, q); return s.DoneTotal == 16 && s.Dead == 4 })

	s := w.Stats()
	if s.Acked != 16 || s.Nacked != 12 { // 4 failing jobs x 3 attempts
		t.Fatalf("stats %+v; want 16 acked, 12 nacked", s)
	}
}

// Heartbeats keep a job that outlives its lease from being reaped.
func TestHeartbeatKeepsLongJobAlive(t *testing.T) {
	c, q := setup(t)
	enqueueN(t, c, q, 1, func(int) string { return "slow" })
	var runs atomic.Int32
	w := New(c, Config{Queue: q, Concurrency: 1, Visibility: 300 * time.Millisecond, Wait: 200 * time.Millisecond, Log: quiet},
		func(ctx context.Context, _ *jqv1.Job) error {
			runs.Add(1)
			select {
			case <-time.After(1200 * time.Millisecond): // 4x the lease
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})

	runUntil(t, w, func() bool { return stats(t, c, q).DoneTotal == 1 })

	if runs.Load() != 1 || w.Stats().LostLeases != 0 {
		t.Fatalf("ran %d times, lost %d leases; want 1 run, 0 lost", runs.Load(), w.Stats().LostLeases)
	}
	if s := stats(t, c, q); s.RetriedTotal != 0 || s.StaleRejectedTotal != 0 {
		t.Fatalf("queue stats %+v; the lease should never have expired", s)
	}
}

// A handler that ignores its lease (no heartbeat possible because the
// heartbeat is slower than the lease) loses the job; the worker discards
// its result instead of acking, and the job is done exactly once.
func TestLostLeaseIsNotAcked(t *testing.T) {
	c, q := setup(t)
	enqueueN(t, c, q, 1, func(int) string { return "x" })
	var runs atomic.Int32
	w := New(c, Config{
		Queue: q, Concurrency: 2, Visibility: 100 * time.Millisecond,
		HeartbeatEvery: 400 * time.Millisecond, // too slow on purpose
		Wait:           200 * time.Millisecond, Log: quiet,
	}, func(ctx context.Context, _ *jqv1.Job) error {
		if runs.Add(1) == 1 {
			// First run: outlive the lease; the reaper hands the job on.
			select {
			case <-time.After(600 * time.Millisecond):
			case <-ctx.Done():
			}
		}
		return nil
	})

	runUntil(t, w, func() bool {
		return stats(t, c, q).DoneTotal == 1 && w.Stats().LostLeases+w.Stats().StaleRejections == 1
	})

	if runs.Load() < 2 {
		t.Fatalf("job ran %d times; the expired lease should have caused a second run", runs.Load())
	}
	if s := stats(t, c, q); s.DoneTotal != 1 {
		t.Fatalf("done %d; want exactly 1", s.DoneTotal)
	}
}

// Shutdown waits for running jobs to finish and acks them.
func TestGracefulShutdownFinishesRunningJobs(t *testing.T) {
	c, q := setup(t)
	enqueueN(t, c, q, 3, func(i int) string { return fmt.Sprint(i) })
	started := make(chan struct{}, 3)
	w := New(c, Config{Queue: q, Concurrency: 3, Wait: 200 * time.Millisecond, Log: quiet},
		func(context.Context, *jqv1.Job) error {
			started <- struct{}{}
			time.Sleep(400 * time.Millisecond)
			return nil
		})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	for range 3 {
		<-started
	}
	cancel() // shut down while all three are running
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if s := w.Stats(); s.Acked != 3 {
		t.Fatalf("acked %d; shutdown should let running jobs finish", s.Acked)
	}
}
