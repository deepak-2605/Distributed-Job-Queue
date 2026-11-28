// Command server runs the gRPC job queue API and the lease reaper.
//
// It holds no state: every replica talks to the same Redis, and any replica
// can be killed at any time.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	jqv1 "github.com/deepak-2605/Distributed-Job-Queue/gen/jobqueue/v1"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/api"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/metrics"
	"github.com/deepak-2605/Distributed-Job-Queue/internal/store"
)

func main() {
	listen := flag.String("listen", ":7070", "gRPC listen address")
	redisAddr := flag.String("redis", envOr("REDIS_ADDR", "localhost:6379"), "Redis address")
	reapEvery := flag.Duration("reap-interval", time.Second, "how often to reclaim expired leases")
	retention := flag.Duration("retention", time.Hour, "how long done jobs stay readable")
	drain := flag.Duration("drain-timeout", 10*time.Second, "time to finish in-flight RPCs on shutdown")
	metricsAddr := flag.String("metrics-addr", ":9090", "HTTP address for /metrics and /healthz; empty disables")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, PoolSize: 256})
	defer func() { _ = rdb.Close() }()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Error("redis unreachable", "addr", *redisAddr, "err", err)
		os.Exit(1)
	}
	st := store.New(rdb, store.Config{Retention: *retention})

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
	gs := grpc.NewServer(grpc.UnaryInterceptor(metrics.UnaryInterceptor()))
	jqv1.RegisterJobQueueServiceServer(gs, api.New(st, log))
	if *metricsAddr != "" {
		reg := metrics.Registry()
		metrics.RegisterServer(reg, st, log)
		go metrics.Serve(ctx, *metricsAddr, reg, log)
	}
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	reflection.Register(gs) // lets grpcurl list and call the API

	go api.Reaper(ctx, st, *reapEvery, log)
	go func() {
		<-ctx.Done()
		log.Info("shutting down")
		hs.Shutdown() // report NOT_SERVING so load balancers stop sending
		done := make(chan struct{})
		go func() { gs.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(*drain):
			gs.Stop()
		}
	}()

	log.Info("serving", "addr", lis.Addr().String(), "redis", *redisAddr)
	if err := gs.Serve(lis); err != nil {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
