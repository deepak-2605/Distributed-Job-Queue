package store

// These tests run against a real Redis (REDIS_ADDR, set by `make test` and
// by CI), because the point is to test the Lua scripts as Redis runs them.
// Each test gets its own queue, so tests never see each other's jobs.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/deepak-2605/Distributed-Job-Queue/internal/backoff"
)

// fast backoff so retry tests don't wait seconds.
var fastBackoff = backoff.Policy{Base: 20 * time.Millisecond, Cap: 40 * time.Millisecond}

func newTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set; run `make up` and `make test`")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 15}) // own DB: other packages' test reapers and a running server (DB 0) sweep every queue in theirs
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis at %s: %v", addr, err)
	}
	name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	queue := fmt.Sprintf("t_%s_%s", name, uuid.NewString()[:8])
	if len(queue) > 64 {
		queue = queue[len(queue)-64:]
	}
	t.Cleanup(func() {
		for key := range rdb.Scan(ctx, 0, "jq:{"+queue+"}:*", 1000).Iterator().Vals(ctx) {
			rdb.Del(ctx, key)
		}
		rdb.SRem(ctx, queuesKey, queue)
		_ = rdb.Close()
	})
	return New(rdb, Config{Backoff: fastBackoff}), queue
}

func enqueue(t *testing.T, s *Store, p EnqueueParams) string {
	t.Helper()
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 5
	}
	id, _, err := s.Enqueue(context.Background(), p)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return id
}

func leaseOne(t *testing.T, s *Store, queue string, vis time.Duration) Job {
	t.Helper()
	jobs, err := s.Lease(context.Background(), queue, "w1", 1, vis)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("lease returned %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

func mustState(t *testing.T, s *Store, queue, id string, want State) *Job {
	t.Helper()
	j, err := s.Get(context.Background(), queue, id)
	if err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	if j.State != want {
		t.Fatalf("job %s state = %s, want %s", id, j.State, want)
	}
	return j
}

// Test 1: lease then ack. The job is done and leaves inflight.
func TestLeaseThenAck(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	id := enqueue(t, s, EnqueueParams{Queue: q, Payload: []byte("hello")})

	j := leaseOne(t, s, q, 30*time.Second)
	if j.ID != id || string(j.Payload) != "hello" || j.Token != 1 || j.Attempts != 1 {
		t.Fatalf("leased %+v", j)
	}
	if time.Until(j.Deadline) < 25*time.Second {
		t.Fatalf("deadline %v is not ~30 s out", j.Deadline)
	}
	if err := s.Ack(ctx, q, id, j.Token); err != nil {
		t.Fatalf("ack: %v", err)
	}
	mustState(t, s, q, id, StateDone)

	st, _ := s.Stats(ctx, q)
	if st.Inflight != 0 || st.Done != 1 || st.Ready != [3]int64{} {
		t.Fatalf("stats after ack: %+v", st)
	}
	if more, _ := s.Lease(ctx, q, "w1", 1, time.Second); len(more) != 0 {
		t.Fatalf("a done job was leased again: %+v", more)
	}
}

// Test 2: lease, let it expire, reap. The job comes back with attempts = 1,
// and the next lease gets token 2.
func TestExpiredLeaseIsReaped(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	id := enqueue(t, s, EnqueueParams{Queue: q})

	leaseOne(t, s, q, 100*time.Millisecond)
	if n, err := s.Reap(ctx, q); err != nil || n != 0 {
		t.Fatalf("reap before expiry = %d, %v; want 0", n, err)
	}

	time.Sleep(150 * time.Millisecond)
	if n, err := s.Reap(ctx, q); err != nil || n != 1 {
		t.Fatalf("reap after expiry = %d, %v; want 1", n, err)
	}
	j := mustState(t, s, q, id, StateDelayed)
	if j.Attempts != 1 || j.LastError != "lease expired" {
		t.Fatalf("after reap: attempts %d, last error %q", j.Attempts, j.LastError)
	}

	time.Sleep(fastBackoff.Cap) // wait out the retry backoff
	again := leaseOne(t, s, q, time.Second)
	if again.ID != id || again.Token != 2 || again.Attempts != 2 {
		t.Fatalf("re-leased %+v, want token 2, attempts 2", again)
	}
}

// Test 3: the zombie worker. A's lease expires, B leases the job (token 2),
// A's ack with token 1 is rejected, B's ack succeeds.
func TestStaleAckIsRejected(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	id := enqueue(t, s, EnqueueParams{Queue: q})

	a := leaseOne(t, s, q, 50*time.Millisecond)
	time.Sleep(80 * time.Millisecond)
	if _, err := s.Reap(ctx, q); err != nil {
		t.Fatal(err)
	}
	time.Sleep(fastBackoff.Cap)
	b := leaseOne(t, s, q, 30*time.Second)
	if b.ID != id || b.Token != a.Token+1 {
		t.Fatalf("B leased %+v; want the same job with token %d", b, a.Token+1)
	}

	if err := s.Ack(ctx, q, id, a.Token); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("A's stale ack: err = %v, want ErrStaleLease", err)
	}
	if _, err := s.Extend(ctx, q, id, a.Token, time.Minute); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("A's stale extend: err = %v, want ErrStaleLease", err)
	}
	if _, _, err := s.Nack(ctx, q, id, a.Token, "boom"); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("A's stale nack: err = %v, want ErrStaleLease", err)
	}
	if err := s.Ack(ctx, q, id, b.Token); err != nil {
		t.Fatalf("B's ack: %v", err)
	}
	if err := s.Ack(ctx, q, id, b.Token); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("second ack: err = %v, want ErrStaleLease", err)
	}

	st, _ := s.Stats(ctx, q)
	if st.StaleRejected != 4 || st.Done != 1 {
		t.Fatalf("stats: %+v; want 4 stale rejections, 1 done", st)
	}
}

// Test 4: nack until max attempts. The job lands in the dead-letter queue,
// and RequeueDead brings it back with attempts reset.
func TestNackUntilDead(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	id := enqueue(t, s, EnqueueParams{Queue: q, MaxAttempts: 3})

	for attempt := 1; attempt <= 3; attempt++ {
		time.Sleep(fastBackoff.Cap) // wait out the previous backoff
		j := leaseOne(t, s, q, time.Second)
		if j.Attempts != attempt {
			t.Fatalf("attempt %d: leased with attempts %d", attempt, j.Attempts)
		}
		state, runAt, err := s.Nack(ctx, q, id, j.Token, fmt.Sprintf("fail %d", attempt))
		if err != nil {
			t.Fatalf("nack %d: %v", attempt, err)
		}
		if attempt < 3 && (state != StateDelayed || runAt.IsZero()) {
			t.Fatalf("nack %d: state %s, run at %v; want delayed", attempt, state, runAt)
		}
		if attempt == 3 && state != StateDead {
			t.Fatalf("final nack: state %s, want dead", state)
		}
	}
	j := mustState(t, s, q, id, StateDead)
	if j.LastError != "fail 3" {
		t.Fatalf("last error %q", j.LastError)
	}
	st, _ := s.Stats(ctx, q)
	if st.Dead != 1 || st.Retried != 2 {
		t.Fatalf("stats: %+v; want 1 dead, 2 retried", st)
	}

	if n, err := s.RequeueDead(ctx, q, nil); err != nil || n != 1 {
		t.Fatalf("requeue = %d, %v", n, err)
	}
	back := leaseOne(t, s, q, time.Second)
	if back.ID != id || back.Attempts != 1 {
		t.Fatalf("requeued job leased as %+v; want attempts reset to 1", back)
	}
}

// Test 5: the same idempotency key twice creates one job.
func TestIdempotentEnqueue(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	p := EnqueueParams{Queue: q, MaxAttempts: 5, IdempotencyKey: "order-42"}

	first, created, err := s.Enqueue(ctx, p)
	if err != nil || !created {
		t.Fatalf("first enqueue: created %v, err %v", created, err)
	}
	second, created, err := s.Enqueue(ctx, p)
	if err != nil || created || second != first {
		t.Fatalf("second enqueue: id %s (first %s), created %v, err %v", second, first, created, err)
	}
	other, created, _ := s.Enqueue(ctx, EnqueueParams{Queue: q, MaxAttempts: 5, IdempotencyKey: "order-43"})
	if !created || other == first {
		t.Fatal("a different key must create a different job")
	}
	st, _ := s.Stats(ctx, q)
	if st.Ready[1] != 2 {
		t.Fatalf("ready = %v, want 2 jobs", st.Ready)
	}
}

// Extend keeps a lease alive past its original deadline.
func TestExtendKeepsLease(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	id := enqueue(t, s, EnqueueParams{Queue: q})

	j := leaseOne(t, s, q, 100*time.Millisecond)
	if _, err := s.Extend(ctx, q, id, j.Token, 10*time.Second); err != nil {
		t.Fatalf("extend: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if n, _ := s.Reap(ctx, q); n != 0 {
		t.Fatalf("reaped an extended lease")
	}
	if err := s.Ack(ctx, q, id, j.Token); err != nil {
		t.Fatalf("ack after extend: %v", err)
	}
}

// A delayed job is not leased before its time.
func TestDelayedJob(t *testing.T) {
	s, q := newTestStore(t)
	id := enqueue(t, s, EnqueueParams{Queue: q, Delay: 200 * time.Millisecond})
	mustState(t, s, q, id, StateDelayed)

	if jobs, _ := s.Lease(context.Background(), q, "w1", 1, time.Second); len(jobs) != 0 {
		t.Fatal("delayed job leased early")
	}
	time.Sleep(250 * time.Millisecond)
	if j := leaseOne(t, s, q, time.Second); j.ID != id {
		t.Fatalf("leased %s, want %s", j.ID, id)
	}
}

// Priorities are weighted 6:3:1 and FIFO within a level.
func TestWeightedPriority(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	order := map[int][]string{}
	for i := 0; i < 10; i++ {
		for _, p := range []int{PriorityHigh, PriorityNormal, PriorityLow} {
			order[p] = append(order[p], enqueue(t, s, EnqueueParams{Queue: q, Priority: p}))
		}
	}

	jobs, err := s.Lease(ctx, q, "w1", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	got := map[int][]string{}
	for _, j := range jobs {
		got[j.Priority] = append(got[j.Priority], j.ID)
	}
	if len(got[1]) != 6 || len(got[2]) != 3 || len(got[3]) != 1 {
		t.Fatalf("picked high %d, normal %d, low %d; want 6, 3, 1", len(got[1]), len(got[2]), len(got[3]))
	}
	for p, ids := range got {
		for i, id := range ids {
			if id != order[p][i] {
				t.Fatalf("priority %d not FIFO: position %d is %s, want %s", p, i, id, order[p][i])
			}
		}
	}

	// When only low-priority jobs remain, they are all handed out.
	rest, _ := s.Lease(ctx, q, "w1", 100, time.Minute)
	if len(rest) != 20 {
		t.Fatalf("second lease got %d jobs, want the remaining 20", len(rest))
	}
}

// Many workers leasing at once never get the same job.
func TestConcurrentLeasesNeverShareAJob(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	const n = 1000
	for i := 0; i < n; i++ {
		enqueue(t, s, EnqueueParams{Queue: q})
	}

	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				jobs, err := s.Lease(ctx, q, fmt.Sprintf("w%d", w), 5, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					seen[j.ID]++
				}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	if len(seen) != n {
		t.Fatalf("leased %d distinct jobs, want %d", len(seen), n)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("job %s leased %d times", id, c)
		}
	}
}

func TestValidation(t *testing.T) {
	s, q := newTestStore(t)
	ctx := context.Background()
	for _, bad := range []string{"", "has space", "{brace}", strings.Repeat("x", 65)} {
		if _, _, err := s.Enqueue(ctx, EnqueueParams{Queue: bad, MaxAttempts: 1}); !errors.Is(err, ErrInvalid) {
			t.Errorf("queue %q: err = %v, want ErrInvalid", bad, err)
		}
	}
	if _, _, err := s.Enqueue(ctx, EnqueueParams{Queue: q, MaxAttempts: 0}); !errors.Is(err, ErrInvalid) {
		t.Errorf("max attempts 0: err = %v", err)
	}
	if _, _, err := s.Enqueue(ctx, EnqueueParams{Queue: q, MaxAttempts: 1, Priority: 4}); !errors.Is(err, ErrInvalid) {
		t.Errorf("priority 4: err = %v", err)
	}
	if err := s.Ack(ctx, q, "no-such-job", 1); !errors.Is(err, ErrNotFound) {
		t.Errorf("ack unknown job: err = %v, want ErrNotFound", err)
	}
}
