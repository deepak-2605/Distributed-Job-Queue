// Package api implements the gRPC JobQueueService on top of the store:
// request validation, defaults, long polling and error codes.
package api

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/metrics"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/store"
)

// Limits and defaults for requests.
const (
	DefaultMaxAttempts = 5
	MaxMaxAttempts     = 100
	DefaultVisibility  = 30 * time.Second
	MinVisibility      = 10 * time.Millisecond
	MaxVisibility      = 12 * time.Hour
	MaxLeaseJobs       = 100
	MaxWait            = 30 * time.Second
	MaxPayloadBytes    = 1 << 20
	MaxIdempotencyKey  = 200
)

// Server implements jqv1.JobQueueServiceServer.
type Server struct {
	jqv1.UnimplementedJobQueueServiceServer
	store *store.Store
	log   *slog.Logger
}

// New returns a server backed by s.
func New(s *store.Store, log *slog.Logger) *Server {
	return &Server{store: s, log: log}
}

func (s *Server) Enqueue(ctx context.Context, req *jqv1.EnqueueRequest) (*jqv1.EnqueueResponse, error) {
	if len(req.GetPayload()) > MaxPayloadBytes {
		return nil, status.Errorf(codes.InvalidArgument, "payload is %d bytes; max %d", len(req.GetPayload()), MaxPayloadBytes)
	}
	if len(req.GetIdempotencyKey()) > MaxIdempotencyKey {
		return nil, status.Errorf(codes.InvalidArgument, "idempotency key longer than %d", MaxIdempotencyKey)
	}
	maxAttempts := int(req.GetMaxAttempts())
	if maxAttempts == 0 {
		maxAttempts = DefaultMaxAttempts
	}
	if maxAttempts < 1 || maxAttempts > MaxMaxAttempts {
		return nil, status.Errorf(codes.InvalidArgument, "max_attempts must be 1-%d", MaxMaxAttempts)
	}
	delay := req.GetDelay().AsDuration()
	if delay < 0 {
		return nil, status.Error(codes.InvalidArgument, "delay must not be negative")
	}

	id, created, err := s.store.Enqueue(ctx, store.EnqueueParams{
		Queue: req.GetQueue(), Payload: req.GetPayload(), Priority: int(req.GetPriority()),
		Delay: delay, MaxAttempts: maxAttempts, IdempotencyKey: req.GetIdempotencyKey(),
	})
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &jqv1.EnqueueResponse{JobId: id, Duplicate: !created}, nil
}

// Lease long-polls: it returns as soon as at least one job is leased, or
// with an empty list once `wait` has passed.
func (s *Server) Lease(ctx context.Context, req *jqv1.LeaseRequest) (*jqv1.LeaseResponse, error) {
	if err := store.ValidateQueue(req.GetQueue()); err != nil {
		return nil, s.toStatus(err)
	}
	maxJobs := int(req.GetMaxJobs())
	if maxJobs == 0 {
		maxJobs = 1
	}
	if maxJobs < 1 || maxJobs > MaxLeaseJobs {
		return nil, status.Errorf(codes.InvalidArgument, "max_jobs must be 1-%d", MaxLeaseJobs)
	}
	vis := req.GetVisibilityTimeout().AsDuration()
	if vis == 0 {
		vis = DefaultVisibility
	}
	if vis < MinVisibility || vis > MaxVisibility {
		return nil, status.Errorf(codes.InvalidArgument, "visibility_timeout must be %v-%v", MinVisibility, MaxVisibility)
	}
	wait := req.GetWait().AsDuration()
	if wait < 0 || wait > MaxWait {
		return nil, status.Errorf(codes.InvalidArgument, "wait must be 0-%v", MaxWait)
	}

	deadline := time.Now().Add(wait)
	for {
		jobs, err := s.store.Lease(ctx, req.GetQueue(), req.GetWorkerId(), maxJobs, vis)
		if err != nil {
			return nil, s.toStatus(err)
		}
		if len(jobs) > 0 {
			out := &jqv1.LeaseResponse{Jobs: make([]*jqv1.LeasedJob, len(jobs))}
			pickup := metrics.PickupLatency.WithLabelValues(req.GetQueue())
			for i := range jobs {
				if !jobs[i].RunAt.IsZero() {
					pickup.Observe(time.Since(jobs[i].RunAt).Seconds())
				}
				out.Jobs[i] = &jqv1.LeasedJob{
					Job:           toProto(&jobs[i]),
					LeaseToken:    jobs[i].Token,
					LeaseDeadline: timestamppb.New(jobs[i].Deadline),
				}
			}
			return out, nil
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return &jqv1.LeaseResponse{}, nil
		}
		// Wait for an enqueue signal. Redis blocks in whole seconds, so wait
		// in 1 s steps; that also picks up delayed jobs that became due,
		// which send no signal.
		if remaining >= time.Second {
			if _, err := s.store.WaitForWork(ctx, req.GetQueue(), time.Second); err != nil && ctx.Err() == nil {
				return nil, s.toStatus(err)
			}
		} else {
			t := time.NewTimer(remaining)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
			}
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
}

func (s *Server) ExtendLease(ctx context.Context, req *jqv1.ExtendLeaseRequest) (*jqv1.ExtendLeaseResponse, error) {
	by := req.GetExtendBy().AsDuration()
	if by == 0 {
		by = DefaultVisibility
	}
	if by < MinVisibility || by > MaxVisibility {
		return nil, status.Errorf(codes.InvalidArgument, "extend_by must be %v-%v", MinVisibility, MaxVisibility)
	}
	d, err := s.store.Extend(ctx, req.GetQueue(), req.GetJobId(), req.GetLeaseToken(), by)
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &jqv1.ExtendLeaseResponse{LeaseDeadline: timestamppb.New(d)}, nil
}

func (s *Server) Ack(ctx context.Context, req *jqv1.AckRequest) (*jqv1.AckResponse, error) {
	if err := s.store.Ack(ctx, req.GetQueue(), req.GetJobId(), req.GetLeaseToken()); err != nil {
		return nil, s.toStatus(err)
	}
	return &jqv1.AckResponse{}, nil
}

func (s *Server) Nack(ctx context.Context, req *jqv1.NackRequest) (*jqv1.NackResponse, error) {
	st, runAt, err := s.store.Nack(ctx, req.GetQueue(), req.GetJobId(), req.GetLeaseToken(), truncate(req.GetError(), 1024))
	if err != nil {
		return nil, s.toStatus(err)
	}
	resp := &jqv1.NackResponse{State: toProtoState(st)}
	if !runAt.IsZero() {
		resp.NextRunAt = timestamppb.New(runAt)
	}
	return resp, nil
}

func (s *Server) GetJob(ctx context.Context, req *jqv1.GetJobRequest) (*jqv1.GetJobResponse, error) {
	j, err := s.store.Get(ctx, req.GetQueue(), req.GetJobId())
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &jqv1.GetJobResponse{Job: toProto(j)}, nil
}

func (s *Server) QueueStats(ctx context.Context, req *jqv1.QueueStatsRequest) (*jqv1.QueueStatsResponse, error) {
	st, err := s.store.Stats(ctx, req.GetQueue())
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &jqv1.QueueStatsResponse{
		ReadyHigh: st.Ready[0], ReadyNormal: st.Ready[1], ReadyLow: st.Ready[2],
		Delayed: st.Delayed, Inflight: st.Inflight, Dead: st.Dead,
		DoneTotal: st.Done, RetriedTotal: st.Retried, StaleRejectedTotal: st.StaleRejected,
	}, nil
}

func (s *Server) RequeueDead(ctx context.Context, req *jqv1.RequeueDeadRequest) (*jqv1.RequeueDeadResponse, error) {
	n, err := s.store.RequeueDead(ctx, req.GetQueue(), req.GetJobIds())
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &jqv1.RequeueDeadResponse{Requeued: n}, nil
}

// toStatus maps store errors to gRPC codes. Anything unexpected is logged
// and returned as INTERNAL without leaking details.
func (s *Server) toStatus(err error) error {
	switch {
	case errors.Is(err, store.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, "job not found")
	case errors.Is(err, store.ErrStaleLease):
		return status.Error(codes.FailedPrecondition, "stale lease token or job not active")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	s.log.Error("store error", "err", err)
	return status.Error(codes.Internal, "internal error")
}

func toProto(j *store.Job) *jqv1.Job {
	p := &jqv1.Job{
		Id: j.ID, Queue: j.Queue, Payload: j.Payload, Priority: jqv1.Priority(j.Priority),
		State: toProtoState(j.State), Attempts: int32(j.Attempts), MaxAttempts: int32(j.MaxAttempts),
		LeaseToken: j.Token, WorkerId: j.WorkerID, LastError: j.LastError,
	}
	if !j.CreatedAt.IsZero() {
		p.CreatedAt = timestamppb.New(j.CreatedAt)
	}
	if !j.RunAt.IsZero() {
		p.RunAt = timestamppb.New(j.RunAt)
	}
	if !j.Deadline.IsZero() {
		p.LeaseDeadline = timestamppb.New(j.Deadline)
	}
	return p
}

func toProtoState(s store.State) jqv1.JobState {
	switch s {
	case store.StateReady:
		return jqv1.JobState_JOB_STATE_READY
	case store.StateDelayed:
		return jqv1.JobState_JOB_STATE_DELAYED
	case store.StateActive:
		return jqv1.JobState_JOB_STATE_ACTIVE
	case store.StateDone:
		return jqv1.JobState_JOB_STATE_DONE
	case store.StateDead:
		return jqv1.JobState_JOB_STATE_DEAD
	}
	return jqv1.JobState_JOB_STATE_UNSPECIFIED
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// Reaper reclaims expired leases on every known queue once per interval
// until ctx ends. Every server runs one; the store makes that safe.
func Reaper(ctx context.Context, st *store.Store, interval time.Duration, log *slog.Logger) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		queues, err := st.Queues(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Warn("reaper: list queues", "err", err)
			}
			continue
		}
		for _, q := range queues {
			n, err := st.Reap(ctx, q)
			if err != nil && ctx.Err() == nil {
				log.Warn("reaper", "queue", q, "err", err)
			}
			if n > 0 {
				metrics.Reaped.WithLabelValues(q).Add(float64(n))
				log.Info("reaped expired leases", "queue", q, "jobs", n)
			}
		}
	}
}
