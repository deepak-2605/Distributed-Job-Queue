// Package ledger is the Postgres record the crash proof is judged against.
// It is not part of the queue: it stands in for "the business effect" a real
// worker would have (charge a card, send an email), so the verifier can
// check what actually happened, independently of what the queue claims.
//
//	expected  every job id the server acknowledged to loadgen (a promise)
//	attempts  one row each time a worker ran a job (duplicates expected)
//	effects   one row per job, written idempotently (primary key)
//
// Delivery is at-least-once, so a job can run twice; the effect is applied
// once because the insert is ON CONFLICT DO NOTHING in the same transaction
// as the attempt row.
package ledger

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schema = `
CREATE TABLE IF NOT EXISTS expected (
	run    text NOT NULL,
	job_id text NOT NULL,
	PRIMARY KEY (run, job_id)
);
CREATE TABLE IF NOT EXISTS effects (
	run     text NOT NULL,
	job_id  text NOT NULL,
	worker  text NOT NULL,
	attempt int  NOT NULL,
	at      timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (run, job_id)
);
CREATE TABLE IF NOT EXISTS attempts (
	id      bigserial PRIMARY KEY,
	run     text NOT NULL,
	job_id  text NOT NULL,
	worker  text NOT NULL,
	attempt int  NOT NULL,
	at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS attempts_run_job ON attempts (run, job_id);
`

// Connect opens a pool and creates the tables if needed. Many processes may
// call it at once; an advisory lock serialises the DDL.
func Connect(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(7070)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("ledger: create schema: %w", err)
	}
	return pool, nil
}

// Apply records one run of a job and applies its effect at most once. It
// reports whether this call applied the effect (false means a redelivery
// that was deduplicated).
func Apply(ctx context.Context, pool *pgxpool.Pool, run, jobID, worker string, attempt int) (applied bool, err error) {
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO attempts (run, job_id, worker, attempt) VALUES ($1, $2, $3, $4)`,
			run, jobID, worker, attempt); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			`INSERT INTO effects (run, job_id, worker, attempt) VALUES ($1, $2, $3, $4)
			 ON CONFLICT (run, job_id) DO NOTHING`,
			run, jobID, worker, attempt)
		applied = tag.RowsAffected() == 1
		return err
	})
	return applied, err
}

// AddExpected records job ids the server acknowledged, in one COPY.
func AddExpected(ctx context.Context, pool *pgxpool.Pool, run string, ids []string) error {
	rows := make([][]any, len(ids))
	for i, id := range ids {
		rows[i] = []any{run, id}
	}
	_, err := pool.CopyFrom(ctx, pgx.Identifier{"expected"}, []string{"run", "job_id"}, pgx.CopyFromRows(rows))
	return err
}

// Report is the verifier's view of one run.
type Report struct {
	Expected    int64 // jobs the server promised to run
	Effects     int64 // jobs whose effect was applied (one row each, by key)
	Missing     int64 // expected but no effect: a lost job
	Extra       int64 // effect without a promise: a job nobody enqueued
	Attempts    int64 // every time any worker ran any job
	Redelivered int64 // jobs run more than once (and deduplicated)
	MaxAttempts int64 // most runs of a single job
}

// Check computes the report for a run.
func Check(ctx context.Context, pool *pgxpool.Pool, run string) (Report, error) {
	var r Report
	// The tables were just bulk-loaded; without fresh statistics the planner
	// can pick a plan that takes minutes instead of milliseconds.
	if _, err := pool.Exec(ctx, "ANALYZE expected, effects, attempts"); err != nil {
		return r, err
	}
	err := pool.QueryRow(ctx, `
		SELECT
		  (SELECT count(*) FROM expected WHERE run = $1),
		  (SELECT count(*) FROM effects  WHERE run = $1),
		  (SELECT count(*) FROM expected e WHERE run = $1
		     AND NOT EXISTS (SELECT 1 FROM effects f WHERE f.run = e.run AND f.job_id = e.job_id)),
		  (SELECT count(*) FROM effects f WHERE run = $1
		     AND NOT EXISTS (SELECT 1 FROM expected e WHERE e.run = f.run AND e.job_id = f.job_id)),
		  (SELECT count(*) FROM attempts WHERE run = $1),
		  (SELECT count(*) FROM (SELECT job_id FROM attempts WHERE run = $1
		     GROUP BY job_id HAVING count(*) > 1) d),
		  (SELECT coalesce(max(c), 0) FROM (SELECT count(*) c FROM attempts WHERE run = $1
		     GROUP BY job_id) m)`, run).
		Scan(&r.Expected, &r.Effects, &r.Missing, &r.Extra, &r.Attempts, &r.Redelivered, &r.MaxAttempts)
	return r, err
}

// MissingIDs returns up to limit expected job ids with no effect.
func MissingIDs(ctx context.Context, pool *pgxpool.Pool, run string, limit int) ([]string, error) {
	rows, err := pool.Query(ctx, `
		SELECT job_id FROM expected e WHERE run = $1
		  AND NOT EXISTS (SELECT 1 FROM effects f WHERE f.run = e.run AND f.job_id = e.job_id)
		ORDER BY job_id LIMIT $2`, run, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
