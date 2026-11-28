// Package worker is the client library for running jobs: it leases jobs up
// to a concurrency limit, keeps each lease alive with heartbeats while the
// handler runs, acks on success, nacks on error, and shuts down gracefully.
//
// The handler must make its effect idempotent (keyed by job id): delivery is
// at-least-once, so a job can run again after a crash or an expired lease.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
)

// Handler runs one job. Return nil to ack, an error to nack (retry). ctx is
// cancelled if the lease is lost (another worker may now own the job) or the
// shutdown deadline passes; the handler should stop promptly when it is.
type Handler func(ctx context.Context, job *jqv1.Job) error

// Config tunes a worker. Zero values take the defaults.
type Config struct {
	Queue           string
	WorkerID        string
	Concurrency     int           // jobs running at once; default 8
	Batch           int           // max jobs per Lease call; default Concurrency
	Visibility      time.Duration // lease length; default 30 s
	HeartbeatEvery  time.Duration // lease extension period; default Visibility / 3
	Wait            time.Duration // long-poll time per Lease; default 5 s
	ShutdownTimeout time.Duration // time to finish running jobs on shutdown; default 10 s
	Log             *slog.Logger

	// AfterAck, if set, runs after a successful ack. Used for crash tests.
	AfterAck func(job *jqv1.Job)
}

// Stats are a worker's counters.
type Stats struct {
	Acked, Nacked   int64
	LostLeases      int64 // heartbeat found the lease gone; result discarded
	StaleRejections int64 // ack/nack rejected as stale
	RPCErrors       int64
}

// Worker runs a handler against a queue. Create it with New, then call Run.
type Worker struct {
	c   jqv1.JobQueueServiceClient
	cfg Config
	h   Handler

	acked, nacked, lost, stale, rpcErrs atomic.Int64
}

// New returns a worker. It does not start until Run is called.
func New(c jqv1.JobQueueServiceClient, cfg Config, h Handler) *Worker {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 8
	}
	if cfg.Batch <= 0 || cfg.Batch > cfg.Concurrency {
		cfg.Batch = cfg.Concurrency
	}
	if cfg.Visibility <= 0 {
		cfg.Visibility = 30 * time.Second
	}
	if cfg.HeartbeatEvery <= 0 {
		cfg.HeartbeatEvery = cfg.Visibility / 3
	}
	if cfg.Wait <= 0 {
		cfg.Wait = 5 * time.Second
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Worker{c: c, cfg: cfg, h: h}
}

// Stats returns a snapshot of the counters.
func (w *Worker) Stats() Stats {
	return Stats{
		Acked: w.acked.Load(), Nacked: w.nacked.Load(), LostLeases: w.lost.Load(),
		StaleRejections: w.stale.Load(), RPCErrors: w.rpcErrs.Load(),
	}
}

// Run leases and runs jobs until ctx is cancelled, then stops leasing and
// waits up to ShutdownTimeout for running jobs. Jobs still running after
// that have their context cancelled; their leases expire and the reaper
// hands them to another worker.
func (w *Worker) Run(ctx context.Context) error {
	if w.cfg.Queue == "" {
		return errors.New("worker: queue is required")
	}
	// Running jobs get their own context so shutdown doesn't cut them off
	// mid-flight; it is cancelled only when the shutdown deadline passes.
	jobBase, cancelJobs := context.WithCancel(context.Background())
	defer cancelJobs()

	slots := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup

	for ctx.Err() == nil {
		// Wait for one free slot, then take any others that are free, up to
		// a batch, so a single Lease call fills the idle capacity.
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			continue
		}
		n := 1
	fill:
		for n < w.cfg.Batch {
			select {
			case slots <- struct{}{}:
				n++
			default:
				break fill
			}
		}

		resp, err := w.c.Lease(ctx, &jqv1.LeaseRequest{
			Queue: w.cfg.Queue, WorkerId: w.cfg.WorkerID, MaxJobs: int32(n),
			Wait: durationpb.New(w.cfg.Wait), VisibilityTimeout: durationpb.New(w.cfg.Visibility),
		})
		got := 0
		if err == nil {
			got = len(resp.Jobs)
		}
		for range n - got {
			<-slots // give back the slots we didn't fill
		}
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			w.rpcErrs.Add(1)
			w.cfg.Log.Warn("lease failed", "err", err)
			sleep(ctx, 500*time.Millisecond)
			continue
		}
		for _, lj := range resp.Jobs {
			wg.Add(1)
			go func() {
				defer func() { <-slots; wg.Done() }()
				w.run(jobBase, lj)
			}()
		}
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.cfg.ShutdownTimeout):
		w.cfg.Log.Warn("shutdown timeout: cancelling running jobs")
		cancelJobs()
		<-done
	}
	return nil
}

// run executes one leased job with heartbeats, then acks or nacks it.
func (w *Worker) run(base context.Context, lj *jqv1.LeasedJob) {
	job, token := lj.Job, lj.LeaseToken
	ctx, cancel := context.WithCancel(base)
	defer cancel()

	var lost atomic.Bool
	stopHB := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(w.cfg.HeartbeatEvery)
		defer t.Stop()
		for {
			select {
			case <-stopHB:
				return
			case <-ctx.Done():
				return
			case <-t.C:
			}
			rctx, rcancel := context.WithTimeout(base, 5*time.Second)
			_, err := w.c.ExtendLease(rctx, &jqv1.ExtendLeaseRequest{
				Queue: w.cfg.Queue, JobId: job.Id, LeaseToken: token,
				ExtendBy: durationpb.New(w.cfg.Visibility),
			})
			rcancel()
			switch status.Code(err) {
			case codes.OK:
			case codes.FailedPrecondition, codes.NotFound:
				// Someone else owns the job now. Stop the handler: its
				// result would be rejected anyway.
				lost.Store(true)
				cancel()
				return
			default:
				w.rpcErrs.Add(1) // transient; try again next tick
			}
		}
	}()

	err := w.call(ctx, job)
	close(stopHB)
	<-hbDone

	if lost.Load() {
		w.lost.Add(1)
		return
	}
	rctx, rcancel := context.WithTimeout(base, 10*time.Second)
	defer rcancel()
	if err == nil {
		_, err = w.c.Ack(rctx, &jqv1.AckRequest{Queue: w.cfg.Queue, JobId: job.Id, LeaseToken: token})
		if w.count(err, &w.acked) && w.cfg.AfterAck != nil {
			w.cfg.AfterAck(job)
		}
		return
	}
	_, nerr := w.c.Nack(rctx, &jqv1.NackRequest{Queue: w.cfg.Queue, JobId: job.Id, LeaseToken: token, Error: err.Error()})
	w.count(nerr, &w.nacked)
}

// call runs the handler, turning a panic into an error so one bad job
// can't take the worker down.
func (w *Worker) call(ctx context.Context, job *jqv1.Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return w.h(ctx, job)
}

// count records the outcome of an ack or nack; it reports success.
func (w *Worker) count(err error, ok *atomic.Int64) bool {
	switch status.Code(err) {
	case codes.OK:
		ok.Add(1)
		return true
	case codes.FailedPrecondition, codes.NotFound:
		w.stale.Add(1)
	default:
		w.rpcErrs.Add(1)
		w.cfg.Log.Warn("ack/nack failed", "err", err)
	}
	return false
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
