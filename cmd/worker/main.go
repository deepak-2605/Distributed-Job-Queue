// Command worker is the demo worker used for the crash proof. Its "business
// effect" is a row in Postgres, applied idempotently (see internal/ledger),
// so a redelivered job is detected and applied only once.
//
// Failpoints crash the process on purpose, with a probability per job:
//
//	-failpoint after-lease:0.001    exit before doing anything
//	-failpoint after-effect:0.001   exit after the effect commits, before the ack
//	-failpoint after-ack:0.001      exit right after the ack
//
// Several can be given, comma-separated. Each crash exits with status 3.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/ledger"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/metrics"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/worker"
)

// Payload is what loadgen puts in each job.
type Payload struct {
	Run string `json:"run"`
	N   int64  `json:"n"`
}

func main() {
	addr := flag.String("addr", envOr("JQ_ADDR", "localhost:7070"), "server address")
	queue := flag.String("queue", "default", "queue to work on")
	id := flag.String("id", "", "worker id; default host-pid")
	dbURL := flag.String("db", envOr("DATABASE_URL", "postgres://jq:jq@localhost:5432/jq?sslmode=disable"), "Postgres URL")
	conc := flag.Int("concurrency", 8, "jobs running at once")
	vis := flag.Duration("visibility", 30*time.Second, "lease length")
	workTime := flag.Duration("work-time", 0, "simulated work per job")
	failRate := flag.Float64("fail-rate", 0, "fraction of runs that return an error (nack)")
	failpoints := flag.String("failpoint", "", "crash points, e.g. after-effect:0.001,after-ack:0.001")
	metricsAddr := flag.String("metrics-addr", "", "HTTP address for /metrics and /healthz, e.g. :9091; empty disables")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if *id == "" {
		host, _ := os.Hostname()
		*id = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	fp, err := parseFailpoints(*failpoints)
	if err != nil {
		log.Error("bad -failpoint", "err", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := ledger.Connect(ctx, *dbURL, int32(*conc+2))
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Error("dial", "err", err)
		os.Exit(1)
	}
	defer func() { _ = conn.Close() }()

	handler := func(ctx context.Context, job *jqv1.Job) error {
		fp.maybeCrash("after-lease", log)
		var p Payload
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return fmt.Errorf("bad payload: %w", err)
		}
		if *workTime > 0 {
			select {
			case <-time.After(*workTime):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if *failRate > 0 && rand.Float64() < *failRate {
			return errors.New("simulated failure")
		}
		if _, err := ledger.Apply(ctx, pool, p.Run, job.Id, *id, int(job.Attempts)); err != nil {
			return fmt.Errorf("apply effect: %w", err)
		}
		fp.maybeCrash("after-effect", log)
		return nil
	}

	timed := func(ctx context.Context, job *jqv1.Job) error {
		start := time.Now()
		err := handler(ctx, job)
		outcome := "ok"
		if err != nil {
			outcome = "error"
		}
		metrics.HandlerDuration.WithLabelValues(*queue, outcome).Observe(time.Since(start).Seconds())
		return err
	}

	w := worker.New(jqv1.NewJobQueueServiceClient(conn), worker.Config{
		Queue: *queue, WorkerID: *id, Concurrency: *conc, Visibility: *vis, Log: log,
		AfterAck: func(*jqv1.Job) { fp.maybeCrash("after-ack", log) },
	}, timed)

	if *metricsAddr != "" {
		reg := metrics.Registry()
		metrics.RegisterWorker(reg, *queue, func() metrics.WorkerStats {
			s := w.Stats()
			return metrics.WorkerStats{Acked: s.Acked, Nacked: s.Nacked, LostLeases: s.LostLeases,
				StaleRejections: s.StaleRejections, RPCErrors: s.RPCErrors}
		})
		go metrics.Serve(ctx, *metricsAddr, reg, log)
	}

	log.Info("worker started", "id", *id, "queue", *queue, "concurrency", *conc, "visibility", *vis)
	if err := w.Run(ctx); err != nil {
		log.Error("worker", "err", err)
		os.Exit(1)
	}
	log.Info("worker stopped", "stats", fmt.Sprintf("%+v", w.Stats()))
}

type failpoints map[string]float64

func parseFailpoints(s string) (failpoints, error) {
	fp := failpoints{}
	if s == "" {
		return fp, nil
	}
	for _, part := range strings.Split(s, ",") {
		name, prob, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, fmt.Errorf("%q: want name:probability", part)
		}
		switch name {
		case "after-lease", "after-effect", "after-ack":
		default:
			return nil, fmt.Errorf("unknown failpoint %q", name)
		}
		p, err := strconv.ParseFloat(prob, 64)
		if err != nil || p < 0 || p > 1 {
			return nil, fmt.Errorf("%q: probability must be 0-1", part)
		}
		fp[name] = p
	}
	return fp, nil
}

func (fp failpoints) maybeCrash(name string, log *slog.Logger) {
	if p := fp[name]; p > 0 && rand.Float64() < p {
		log.Warn("failpoint: crashing", "at", name)
		os.Exit(3)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
