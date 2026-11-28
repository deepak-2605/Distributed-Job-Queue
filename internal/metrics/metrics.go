// Package metrics exposes Prometheus metrics for the server and workers.
//
// Server:
//
//	jq_rpc_total{method,code}               every RPC and its gRPC status code
//	jq_rpc_duration_seconds{method}         RPC latency
//	jq_pickup_latency_seconds{queue}        time a job waited while runnable, until leased
//	jq_reaped_total{queue}                  expired leases reclaimed by this server
//	jq_queue_jobs{queue,state}              ready_high/normal/low, delayed, inflight, dead
//	jq_queue_done_total{queue}, jq_queue_retried_total{queue},
//	jq_queue_stale_rejected_total{queue}    counters kept in Redis, shared by all servers
//
// The jq_queue_* series come from Redis at scrape time, so every server
// reports the same values; dashboards should use max() across servers.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/deepak-2605/Distributed-Job-Queue/internal/store"
)

var (
	rpcTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "jq_rpc_total", Help: "RPCs handled, by method and gRPC status code.",
	}, []string{"method", "code"})

	rpcDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "jq_rpc_duration_seconds", Help: "RPC latency. Lease includes long-poll waiting.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16), // 0.5 ms .. ~16 s
	}, []string{"method"})

	// PickupLatency is how long a job waited, while runnable, before a
	// worker leased it: the queue's own latency, excluding delays.
	PickupLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "jq_pickup_latency_seconds", Help: "Time from a job becoming runnable to being leased.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 17), // 1 ms .. ~65 s
	}, []string{"queue"})

	// Reaped counts expired leases this server reclaimed.
	Reaped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "jq_reaped_total", Help: "Expired leases reclaimed by this server's reaper.",
	}, []string{"queue"})
)

// Registry returns a registry with the process and Go runtime collectors.
func Registry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// RegisterServer adds the server metrics and the queue collector to reg.
func RegisterServer(reg *prometheus.Registry, st *store.Store, log *slog.Logger) {
	reg.MustRegister(rpcTotal, rpcDuration, PickupLatency, Reaped, &queueCollector{st: st, log: log})
}

// UnaryInterceptor records jq_rpc_total and jq_rpc_duration_seconds.
func UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := h(ctx, req)
		method := shortMethod(info.FullMethod)
		rpcTotal.WithLabelValues(method, status.Code(err).String()).Inc()
		rpcDuration.WithLabelValues(method).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

func shortMethod(full string) string {
	for i := len(full) - 1; i >= 0; i-- {
		if full[i] == '/' {
			return full[i+1:]
		}
	}
	return full
}

var (
	queueJobsDesc = prometheus.NewDesc("jq_queue_jobs", "Jobs in each state, read from Redis.", []string{"queue", "state"}, nil)
	doneDesc      = prometheus.NewDesc("jq_queue_done_total", "Jobs acked, all time.", []string{"queue"}, nil)
	retriedDesc   = prometheus.NewDesc("jq_queue_retried_total", "Failures scheduled for retry, all time.", []string{"queue"}, nil)
	staleDesc     = prometheus.NewDesc("jq_queue_stale_rejected_total", "Ack/Nack/Extend calls rejected for a stale lease token.", []string{"queue"}, nil)
)

// queueCollector reads queue stats from Redis on every scrape.
type queueCollector struct {
	st  *store.Store
	log *slog.Logger
}

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- queueJobsDesc
	ch <- doneDesc
	ch <- retriedDesc
	ch <- staleDesc
}

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	queues, err := c.st.Queues(ctx)
	if err != nil {
		c.log.Warn("metrics: list queues", "err", err)
		return
	}
	for _, q := range queues {
		s, err := c.st.Stats(ctx, q)
		if err != nil {
			c.log.Warn("metrics: queue stats", "queue", q, "err", err)
			continue
		}
		g := func(state string, v int64) {
			ch <- prometheus.MustNewConstMetric(queueJobsDesc, prometheus.GaugeValue, float64(v), q, state)
		}
		g("ready_high", s.Ready[0])
		g("ready_normal", s.Ready[1])
		g("ready_low", s.Ready[2])
		g("delayed", s.Delayed)
		g("inflight", s.Inflight)
		g("dead", s.Dead)
		ch <- prometheus.MustNewConstMetric(doneDesc, prometheus.CounterValue, float64(s.Done), q)
		ch <- prometheus.MustNewConstMetric(retriedDesc, prometheus.CounterValue, float64(s.Retried), q)
		ch <- prometheus.MustNewConstMetric(staleDesc, prometheus.CounterValue, float64(s.StaleRejected), q)
	}
}

// WorkerStats is what a worker reports; it matches worker.Stats.
type WorkerStats struct {
	Acked, Nacked, LostLeases, StaleRejections, RPCErrors int64
}

// HandlerDuration is how long the worker's handler took per job.
var HandlerDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name: "jq_worker_handler_seconds", Help: "Handler run time per job, by outcome (ok or error).",
	Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
}, []string{"queue", "outcome"})

// RegisterWorker adds worker counters, read from stats on each scrape.
func RegisterWorker(reg *prometheus.Registry, queue string, stats func() WorkerStats) {
	counter := func(name, help string, v func(WorkerStats) int64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: name, Help: help, ConstLabels: prometheus.Labels{"queue": queue},
		}, func() float64 { return float64(v(stats())) })
	}
	reg.MustRegister(
		HandlerDuration,
		counter("jq_worker_acked_total", "Jobs this worker acked.", func(s WorkerStats) int64 { return s.Acked }),
		counter("jq_worker_nacked_total", "Jobs this worker nacked.", func(s WorkerStats) int64 { return s.Nacked }),
		counter("jq_worker_lost_leases_total", "Jobs abandoned because the lease was lost.", func(s WorkerStats) int64 { return s.LostLeases }),
		counter("jq_worker_stale_rejections_total", "Acks/nacks rejected as stale.", func(s WorkerStats) int64 { return s.StaleRejections }),
		counter("jq_worker_rpc_errors_total", "Failed RPCs to the server.", func(s WorkerStats) int64 { return s.RPCErrors }),
	)
}

// Serve runs an HTTP server with /metrics and /healthz until ctx ends.
func Serve(ctx context.Context, addr string, reg *prometheus.Registry, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("metrics listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Error("metrics server", "err", err)
	}
}
