// Package store keeps the queue in Redis. Every state change is one Lua
// script, so Redis applies it atomically and API servers hold no state.
//
// Keys for a queue q all carry the hash tag {q}, so they would share a slot
// under Redis Cluster:
//
//	jq:{q}:job:<id>    hash: payload, state, attempts, token, deadline, ...
//	jq:{q}:ready:<p>   sorted set per priority (1 high, 2 normal, 3 low), FIFO by sequence
//	jq:{q}:delayed     sorted set by run_at: scheduled jobs and retries in backoff
//	jq:{q}:inflight    sorted set by lease deadline
//	jq:{q}:dead        sorted set by time of death (the dead-letter queue)
//	jq:{q}:idem:<key>  string with TTL: the job an idempotency key created
//	jq:{q}:signal      list that wakes long-polling leases
//	jq:{q}:stats       hash of counters: done, retried, stale_rejected
//
// Scripts read the clock with Redis TIME, never the caller's, so clock skew
// between servers cannot expire a lease early.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/deepak-2605/Distributed-Job-Queue/internal/backoff"
)

var (
	// ErrNotFound means the job does not exist or its retention expired.
	ErrNotFound = errors.New("store: job not found")
	// ErrStaleLease means the caller's lease token is not the job's current
	// one, or the job is no longer active (acked, reaped, or dead).
	ErrStaleLease = errors.New("store: stale lease token or job not active")
	// ErrInvalid wraps argument errors.
	ErrInvalid = errors.New("store: invalid argument")
)

// State is a job's lifecycle state.
type State string

const (
	StateReady   State = "ready"
	StateDelayed State = "delayed"
	StateActive  State = "active"
	StateDone    State = "done"
	StateDead    State = "dead"
)

// Priorities. Lower is more urgent.
const (
	PriorityHigh   = 1
	PriorityNormal = 2
	PriorityLow    = 3
)

// Job is a job as stored, plus the lease fields when it was just leased.
type Job struct {
	ID          string
	Queue       string
	Payload     []byte
	Priority    int
	State       State
	Attempts    int
	MaxAttempts int
	Token       int64
	WorkerID    string
	LastError   string
	CreatedAt   time.Time
	RunAt       time.Time
	Deadline    time.Time // zero unless active
}

// Stats are a queue's counts.
type Stats struct {
	Ready                        [3]int64 // index 0 = high, 1 = normal, 2 = low
	Delayed, Inflight, Dead      int64
	Done, Retried, StaleRejected int64
}

// Config tunes the store. Zero values take the defaults.
type Config struct {
	Retention      time.Duration  // how long a done job stays readable; default 1 h
	IdempotencyTTL time.Duration  // how long an idempotency key dedupes; default 24 h
	Backoff        backoff.Policy // retry delays; default backoff.Default
	PromoteLimit   int            // delayed jobs promoted per lease call; default 1000
	ReapBatch      int            // expired leases handled per Reap call; default 500
}

// Store is safe for concurrent use.
type Store struct {
	rdb   *redis.Client
	cfg   Config
	known sync.Map // queues already registered for the reaper

	enqueue, lease, extend, ack, fail, expired, requeue *redis.Script
}

//go:embed scripts/*.lua
var scriptFS embed.FS

func script(name string) *redis.Script {
	src, err := scriptFS.ReadFile("scripts/" + name + ".lua")
	if err != nil {
		panic(err) // embedded at build time; cannot fail at run time
	}
	return redis.NewScript(string(src))
}

// New returns a store on rdb.
func New(rdb *redis.Client, cfg Config) *Store {
	if cfg.Retention <= 0 {
		cfg.Retention = time.Hour
	}
	if cfg.IdempotencyTTL <= 0 {
		cfg.IdempotencyTTL = 24 * time.Hour
	}
	if cfg.Backoff.Base <= 0 {
		cfg.Backoff = backoff.Default
	}
	if cfg.PromoteLimit <= 0 {
		cfg.PromoteLimit = 1000
	}
	if cfg.ReapBatch <= 0 {
		cfg.ReapBatch = 500
	}
	return &Store{
		rdb: rdb, cfg: cfg,
		enqueue: script("enqueue"), lease: script("lease"), extend: script("extend"),
		ack: script("ack"), fail: script("fail"), expired: script("expired"),
		requeue: script("requeue"),
	}
}

const queuesKey = "jq:queues" // set of every queue name, for the reaper

var queueName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// ValidateQueue checks a queue name: 1-64 letters, digits, '_', '.', '-'.
// Braces are excluded because the name goes inside a Redis hash tag.
func ValidateQueue(q string) error {
	if !queueName.MatchString(q) {
		return fmt.Errorf("%w: queue name %q must be 1-64 of [A-Za-z0-9_.-]", ErrInvalid, q)
	}
	return nil
}

type keys struct{ p string }

func keysFor(queue string) keys       { return keys{"jq:{" + queue + "}:"} }
func (k keys) job(id string) string   { return k.p + "job:" + id }
func (k keys) jobPrefix() string      { return k.p + "job:" }
func (k keys) ready(prio int) string  { return k.p + "ready:" + strconv.Itoa(prio) }
func (k keys) delayed() string        { return k.p + "delayed" }
func (k keys) inflight() string       { return k.p + "inflight" }
func (k keys) dead() string           { return k.p + "dead" }
func (k keys) seq() string            { return k.p + "seq" }
func (k keys) pick() string           { return k.p + "pick" }
func (k keys) stats() string          { return k.p + "stats" }
func (k keys) signal() string         { return k.p + "signal" }
func (k keys) idem(key string) string { return k.p + "idem:" + key }
func (k keys) readyAll() [3]string    { return [3]string{k.ready(1), k.ready(2), k.ready(3)} }

// EnqueueParams describes a new job.
type EnqueueParams struct {
	Queue          string
	Payload        []byte
	Priority       int           // PriorityHigh..PriorityLow; 0 means normal
	Delay          time.Duration // run no earlier than now + Delay
	MaxAttempts    int           // must be >= 1
	IdempotencyKey string        // optional
}

// Enqueue adds a job and returns its id. created is false when the
// idempotency key matched an earlier job, whose id is returned instead.
func (s *Store) Enqueue(ctx context.Context, p EnqueueParams) (id string, created bool, err error) {
	if err := ValidateQueue(p.Queue); err != nil {
		return "", false, err
	}
	if p.Priority == 0 {
		p.Priority = PriorityNormal
	}
	if p.Priority < PriorityHigh || p.Priority > PriorityLow {
		return "", false, fmt.Errorf("%w: priority %d", ErrInvalid, p.Priority)
	}
	if p.MaxAttempts < 1 {
		return "", false, fmt.Errorf("%w: max attempts %d", ErrInvalid, p.MaxAttempts)
	}
	if p.Delay < 0 {
		p.Delay = 0
	}

	uid, err := uuid.NewV7() // time-ordered, so ids sort roughly by creation
	if err != nil {
		return "", false, err
	}
	id = uid.String()
	k := keysFor(p.Queue)
	hasIdem, idemKey := "0", k.idem("")
	if p.IdempotencyKey != "" {
		hasIdem, idemKey = "1", k.idem(p.IdempotencyKey)
	}

	res, err := s.enqueue.Run(ctx, s.rdb,
		[]string{k.job(id), k.ready(p.Priority), k.delayed(), idemKey, k.signal(), k.seq()},
		id, p.Queue, p.Payload, p.Priority, p.MaxAttempts, p.Delay.Milliseconds(),
		hasIdem, s.cfg.IdempotencyTTL.Milliseconds(),
	).Slice()
	if err != nil {
		return "", false, err
	}
	if err := s.registerQueue(ctx, p.Queue); err != nil {
		return "", false, err
	}
	return str(res[1]), num(res[0]) == 1, nil
}

func (s *Store) registerQueue(ctx context.Context, q string) error {
	if _, ok := s.known.Load(q); ok {
		return nil
	}
	if err := s.rdb.SAdd(ctx, queuesKey, q).Err(); err != nil {
		return err
	}
	s.known.Store(q, struct{}{})
	return nil
}

// Queues returns every queue that has had a job enqueued.
func (s *Store) Queues(ctx context.Context) ([]string, error) {
	return s.rdb.SMembers(ctx, queuesKey).Result()
}

// Lease hands out up to max jobs, each with a new lease token and a deadline
// of now + visibility. It returns an empty slice when nothing is ready; it
// never blocks (see WaitForWork).
func (s *Store) Lease(ctx context.Context, queue, worker string, max int, visibility time.Duration) ([]Job, error) {
	if err := ValidateQueue(queue); err != nil {
		return nil, err
	}
	if max < 1 || visibility <= 0 {
		return nil, fmt.Errorf("%w: max %d, visibility %v", ErrInvalid, max, visibility)
	}
	k := keysFor(queue)
	r := k.readyAll()
	rows, err := s.lease.Run(ctx, s.rdb,
		[]string{r[0], r[1], r[2], k.delayed(), k.inflight(), k.seq(), k.pick()},
		k.jobPrefix(), visibility.Milliseconds(), worker, max, s.cfg.PromoteLimit,
	).Slice()
	if err != nil {
		return nil, err
	}

	jobs := make([]Job, 0, len(rows))
	for _, row := range rows {
		f, ok := row.([]any)
		if !ok || len(f) != 9 {
			return nil, fmt.Errorf("store: unexpected lease row %v", row)
		}
		jobs = append(jobs, Job{
			ID: str(f[0]), Queue: queue, Token: num(f[1]), Deadline: ms(num(f[2])),
			Payload: []byte(str(f[3])), Priority: int(num(f[4])), State: StateActive,
			Attempts: int(num(f[5])), MaxAttempts: int(num(f[6])),
			CreatedAt: ms(num(f[7])), RunAt: ms(num(f[8])), WorkerID: worker,
		})
	}
	return jobs, nil
}

// WaitForWork blocks until an enqueue signals the queue or d passes. It
// returns true if signalled. Redis blocks in whole seconds, so d is rounded
// down to at least 1 s.
func (s *Store) WaitForWork(ctx context.Context, queue string, d time.Duration) (bool, error) {
	if d < time.Second {
		d = time.Second
	}
	_, err := s.rdb.BLPop(ctx, d.Truncate(time.Second), keysFor(queue).signal()).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	return err == nil, err
}

// Extend sets a leased job's deadline to now + by, if token is current.
func (s *Store) Extend(ctx context.Context, queue, id string, token int64, by time.Duration) (time.Time, error) {
	if err := ValidateQueue(queue); err != nil {
		return time.Time{}, err
	}
	k := keysFor(queue)
	res, err := s.extend.Run(ctx, s.rdb, []string{k.job(id), k.inflight(), k.stats()},
		id, token, by.Milliseconds()).Slice()
	if err != nil {
		return time.Time{}, err
	}
	if err := code(res); err != nil {
		return time.Time{}, err
	}
	return ms(num(res[1])), nil
}

// Ack marks a leased job done, if token is current.
func (s *Store) Ack(ctx context.Context, queue, id string, token int64) error {
	if err := ValidateQueue(queue); err != nil {
		return err
	}
	k := keysFor(queue)
	res, err := s.ack.Run(ctx, s.rdb, []string{k.job(id), k.inflight(), k.stats()},
		id, token, s.cfg.Retention.Milliseconds()).Slice()
	if err != nil {
		return err
	}
	return code(res)
}

// Nack records a failure, if token is current. The job retries after the
// backoff for its attempt count, or goes dead when out of attempts. It
// returns the new state and, when retrying, when it will next run.
func (s *Store) Nack(ctx context.Context, queue, id string, token int64, msg string) (State, time.Time, error) {
	if err := ValidateQueue(queue); err != nil {
		return "", time.Time{}, err
	}
	return s.failJob(ctx, keysFor(queue), id, token, msg, false)
}

func (s *Store) failJob(ctx context.Context, k keys, id string, token int64, msg string, reaper bool) (State, time.Time, error) {
	attempts, err := s.rdb.HGet(ctx, k.job(id), "attempts").Int()
	if errors.Is(err, redis.Nil) {
		return "", time.Time{}, ErrNotFound
	}
	if err != nil {
		return "", time.Time{}, err
	}
	delay := s.cfg.Backoff.Next(attempts)
	flag := "0"
	if reaper {
		flag = "1"
	}
	res, err := s.fail.Run(ctx, s.rdb,
		[]string{k.job(id), k.inflight(), k.delayed(), k.dead(), k.stats()},
		id, token, delay.Milliseconds(), msg, flag).Slice()
	if err != nil {
		return "", time.Time{}, err
	}
	switch num(res[0]) {
	case 1:
		return StateDelayed, ms(num(res[1])), nil
	case 2:
		return StateDead, time.Time{}, nil
	case -3:
		return StateActive, time.Time{}, nil // extended meanwhile; reaper leaves it
	}
	return "", time.Time{}, code(res)
}

// Reap reclaims leases that expired by Redis's clock: each job retries after
// a backoff or goes dead. Every server may run it concurrently; the fail
// script re-checks each lease atomically, so a job is never moved twice.
// It returns how many jobs it reclaimed.
func (s *Store) Reap(ctx context.Context, queue string) (int, error) {
	if err := ValidateQueue(queue); err != nil {
		return 0, err
	}
	k := keysFor(queue)
	ids, err := s.expired.Run(ctx, s.rdb, []string{k.inflight()}, s.cfg.ReapBatch).StringSlice()
	if err != nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		token, err := s.rdb.HGet(ctx, k.job(id), "token").Int64()
		if errors.Is(err, redis.Nil) {
			s.rdb.ZRem(ctx, k.inflight(), id) // hash gone; drop the dangling entry
			continue
		}
		if err != nil {
			return n, err
		}
		state, _, err := s.failJob(ctx, k, id, token, "lease expired", true)
		switch {
		case errors.Is(err, ErrStaleLease), errors.Is(err, ErrNotFound):
			continue // acked or re-leased since we looked: nothing to do
		case err != nil:
			return n, err
		case state == StateDelayed || state == StateDead:
			n++
		}
	}
	return n, nil
}

// Get returns a job by id.
func (s *Store) Get(ctx context.Context, queue, id string) (*Job, error) {
	if err := ValidateQueue(queue); err != nil {
		return nil, err
	}
	h, err := s.rdb.HGetAll(ctx, keysFor(queue).job(id)).Result()
	if err != nil {
		return nil, err
	}
	if len(h) == 0 {
		return nil, ErrNotFound
	}
	j := &Job{
		ID: h["id"], Queue: h["queue"], Payload: []byte(h["payload"]),
		State: State(h["state"]), WorkerID: h["worker"], LastError: h["last_error"],
	}
	j.Priority = atoi(h["priority"])
	j.Attempts = atoi(h["attempts"])
	j.MaxAttempts = atoi(h["max_attempts"])
	j.Token = int64(atoi(h["token"]))
	j.CreatedAt = ms(int64(atoi(h["created_at"])))
	j.RunAt = ms(int64(atoi(h["run_at"])))
	if j.State == StateActive {
		j.Deadline = ms(int64(atoi(h["deadline"])))
	}
	return j, nil
}

// Stats returns a queue's counts.
func (s *Store) Stats(ctx context.Context, queue string) (Stats, error) {
	if err := ValidateQueue(queue); err != nil {
		return Stats{}, err
	}
	k := keysFor(queue)
	r := k.readyAll()
	pipe := s.rdb.Pipeline()
	cards := []*redis.IntCmd{
		pipe.ZCard(ctx, r[0]), pipe.ZCard(ctx, r[1]), pipe.ZCard(ctx, r[2]),
		pipe.ZCard(ctx, k.delayed()), pipe.ZCard(ctx, k.inflight()), pipe.ZCard(ctx, k.dead()),
	}
	counters := pipe.HGetAll(ctx, k.stats())
	if _, err := pipe.Exec(ctx); err != nil {
		return Stats{}, err
	}
	c := counters.Val()
	return Stats{
		Ready:   [3]int64{cards[0].Val(), cards[1].Val(), cards[2].Val()},
		Delayed: cards[3].Val(), Inflight: cards[4].Val(), Dead: cards[5].Val(),
		Done: int64(atoi(c["done"])), Retried: int64(atoi(c["retried"])),
		StaleRejected: int64(atoi(c["stale_rejected"])),
	}, nil
}

// RequeueDead moves dead jobs back with attempts reset. With no ids it
// requeues every dead job. It returns how many were requeued.
func (s *Store) RequeueDead(ctx context.Context, queue string, ids []string) (int64, error) {
	if err := ValidateQueue(queue); err != nil {
		return 0, err
	}
	k := keysFor(queue)
	run := func(batch []string) (int64, error) {
		args := make([]any, 0, len(batch)+1)
		args = append(args, k.jobPrefix())
		for _, id := range batch {
			args = append(args, id)
		}
		return s.requeue.Run(ctx, s.rdb, []string{k.dead(), k.delayed()}, args...).Int64()
	}

	var total int64
	if len(ids) > 0 {
		for len(ids) > 0 {
			n := min(len(ids), 500)
			c, err := run(ids[:n])
			if err != nil {
				return total, err
			}
			total += c
			ids = ids[n:]
		}
		return total, nil
	}
	for {
		batch, err := s.rdb.ZRange(ctx, k.dead(), 0, 499).Result()
		if err != nil || len(batch) == 0 {
			return total, err
		}
		c, err := run(batch)
		if err != nil {
			return total, err
		}
		total += c
	}
}

// code maps a script's status code to an error.
func code(res []any) error {
	if len(res) == 0 {
		return errors.New("store: empty script reply")
	}
	switch num(res[0]) {
	case -1:
		return ErrNotFound
	case -2:
		return ErrStaleLease
	}
	return nil
}

func num(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}

func str(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func atoi(s string) int {
	n, _ := strconv.ParseInt(s, 10, 64)
	return int(n)
}

func ms(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v)
}
