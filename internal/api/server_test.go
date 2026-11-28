package api

// End-to-end through gRPC (in-memory listener) against a real Redis.

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/store"
)

func newClient(t *testing.T) (jqv1.JobQueueServiceClient, string) {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set; run `make up` and `make test`")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 14}) // own DB: other packages' test reapers and a running server (DB 0) sweep every queue in theirs
	queue := fmt.Sprintf("t_api_%s", uuid.NewString()[:8])
	t.Cleanup(func() {
		ctx := context.Background()
		for key := range rdb.Scan(ctx, 0, "jq:{"+queue+"}:*", 1000).Iterator().Vals(ctx) {
			rdb.Del(ctx, key)
		}
		rdb.SRem(ctx, "jq:queues", queue)
		_ = rdb.Close()
	})

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	jqv1.RegisterJobQueueServiceServer(gs, New(store.New(rdb, store.Config{}), slog.New(slog.NewTextHandler(io.Discard, nil))))
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return jqv1.NewJobQueueServiceClient(conn), queue
}

// A waiting Lease returns as soon as a job is enqueued, not at the end of
// its wait.
func TestLeaseLongPollWakesOnEnqueue(t *testing.T) {
	c, q := newClient(t)
	ctx := context.Background()

	type result struct {
		resp *jqv1.LeaseResponse
		err  error
		took time.Duration
	}
	done := make(chan result, 1)
	go func() {
		start := time.Now()
		resp, err := c.Lease(ctx, &jqv1.LeaseRequest{Queue: q, WorkerId: "w1", Wait: durationpb.New(10 * time.Second)})
		done <- result{resp, err, time.Since(start)}
	}()

	time.Sleep(300 * time.Millisecond) // let the lease start waiting
	enq, err := c.Enqueue(ctx, &jqv1.EnqueueRequest{Queue: q, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}

	r := <-done
	if r.err != nil {
		t.Fatalf("lease: %v", r.err)
	}
	if len(r.resp.Jobs) != 1 || r.resp.Jobs[0].Job.Id != enq.JobId {
		t.Fatalf("lease returned %+v, want job %s", r.resp.Jobs, enq.JobId)
	}
	if r.took > 2*time.Second {
		t.Fatalf("lease took %v; the enqueue should have woken it", r.took)
	}
}

// An empty queue with a short wait returns an empty list, not an error.
func TestLeaseEmptyAfterWait(t *testing.T) {
	c, q := newClient(t)
	start := time.Now()
	resp, err := c.Lease(context.Background(), &jqv1.LeaseRequest{Queue: q, Wait: durationpb.New(300 * time.Millisecond)})
	if err != nil || len(resp.Jobs) != 0 {
		t.Fatalf("lease = %+v, %v; want empty", resp, err)
	}
	if took := time.Since(start); took < 250*time.Millisecond || took > 2*time.Second {
		t.Fatalf("waited %v, want ~300 ms", took)
	}
}

func TestErrorCodes(t *testing.T) {
	c, q := newClient(t)
	ctx := context.Background()

	enq, _ := c.Enqueue(ctx, &jqv1.EnqueueRequest{Queue: q})
	lease, err := c.Lease(ctx, &jqv1.LeaseRequest{Queue: q})
	if err != nil || len(lease.Jobs) != 1 {
		t.Fatalf("lease: %+v, %v", lease, err)
	}
	token := lease.Jobs[0].LeaseToken

	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"stale token", call(c.Ack(ctx, &jqv1.AckRequest{Queue: q, JobId: enq.JobId, LeaseToken: token + 1})), codes.FailedPrecondition},
		{"unknown job", call(c.Ack(ctx, &jqv1.AckRequest{Queue: q, JobId: "nope", LeaseToken: 1})), codes.NotFound},
		{"bad queue", call(c.Enqueue(ctx, &jqv1.EnqueueRequest{Queue: "bad queue"})), codes.InvalidArgument},
		{"too many jobs", call(c.Lease(ctx, &jqv1.LeaseRequest{Queue: q, MaxJobs: 101})), codes.InvalidArgument},
		{"wait too long", call(c.Lease(ctx, &jqv1.LeaseRequest{Queue: q, Wait: durationpb.New(time.Minute)})), codes.InvalidArgument},
		{"valid ack", call(c.Ack(ctx, &jqv1.AckRequest{Queue: q, JobId: enq.JobId, LeaseToken: token})), codes.OK},
		{"double ack", call(c.Ack(ctx, &jqv1.AckRequest{Queue: q, JobId: enq.JobId, LeaseToken: token})), codes.FailedPrecondition},
	}
	for _, tc := range cases {
		if got := status.Code(tc.err); got != tc.want {
			t.Errorf("%s: code %v, want %v (err %v)", tc.name, got, tc.want, tc.err)
		}
	}

	stats, err := c.QueueStats(ctx, &jqv1.QueueStatsRequest{Queue: q})
	if err != nil || stats.DoneTotal != 1 || stats.StaleRejectedTotal != 2 {
		t.Fatalf("stats = %+v, %v", stats, err)
	}
}

func call[T any](_ T, err error) error { return err }
