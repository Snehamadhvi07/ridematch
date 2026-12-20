// Command server runs the RideMatch gRPC service.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "github.com/Snehamadhvi07/ridematch/gen/ridematch/v1"
	"github.com/Snehamadhvi07/ridematch/internal/dispatch"
	"github.com/Snehamadhvi07/ridematch/internal/service"
	"github.com/Snehamadhvi07/ridematch/internal/store"
)

func main() {
	addr := flag.String("addr", ":50051", "gRPC listen address")
	dbURL := flag.String("database-url", envOr("DATABASE_URL", "postgres://ridematch@localhost:5433/ridematch?sslmode=disable"), "PostgreSQL URL")
	redisAddr := flag.String("redis-addr", envOr("REDIS_ADDR", "localhost:6379"), "Redis address")
	radiusKm := flag.Float64("radius-km", 5, "max distance from pickup to a matched driver")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(*addr, *dbURL, *redisAddr, *radiusKm, logger); err != nil {
		logger.Error("server stopped", "err", err)
		os.Exit(1)
	}
}

func run(addr, dbURL, redisAddr string, radiusKm float64, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	trips, err := store.New(startCtx, dbURL)
	if err != nil {
		return err
	}
	defer trips.Close()
	if err := trips.Migrate(startCtx); err != nil {
		return err
	}

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	if err := rdb.Ping(startCtx).Err(); err != nil {
		return fmt.Errorf("connect to redis at %s: %w", redisAddr, err)
	}

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	srv := grpc.NewServer()
	pb.RegisterRideMatchServer(srv, service.New(trips, dispatch.New(rdb), radiusKm, logger))
	// Lets tools like grpcurl discover the API without the .proto file.
	reflection.Register(srv)

	go func() {
		<-ctx.Done()
		logger.Info("shutting down")
		srv.GracefulStop()
	}()

	logger.Info("listening", "addr", addr, "radius_km", radiusKm)
	return srv.Serve(lis)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
