package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/omniparser/internal/master"
	"github.com/omniparser/pkg/redis"
)

func main() {
	// Configure JSON logging for production
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	slog.Info("starting master node")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Initialize Redis
	redisAddr := "localhost:6379"
	rdb, err := redis.NewClient(redisAddr, "", 0)
	if err != nil {
		slog.Error("failed to connect to redis", "error", err)
		os.Exit(1)
	}

	// 2. Initialize Master Controller
	controller := master.NewController(rdb)

	// Simulating Master node routine assigning work
	go func() {
		// Wait 2 seconds assuming the worker takes a second to boot up
		time.Sleep(2 * time.Second)
		
		workerAddr := "localhost:50051"
		workerID := "worker-node-1"
		symbol := "btcusdt" // Must be lowercase for Binance streams
		
		slog.Info("assigning task to worker", "worker", workerID, "symbol", symbol)
		
		assignCtx, assignCancel := context.WithTimeout(ctx, 5*time.Second)
		defer assignCancel()
		
		err := controller.AssignPair(assignCtx, workerID, workerAddr, symbol, "binance")
		if err != nil {
			slog.Error("failed to assign pair", "error", err)
		}
	}()

	// 3. Graceful Shutdown Hook
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	
	<-c // Block here until interrupt pattern matches
	slog.Info("SIGTERM received, shutting down master node...")

	cancel() // Stops ongoing operations requiring Context

	// Safely close redis
	if err := rdb.Close(); err != nil {
		slog.Error("error closing redis client", "error", err)
	}

	slog.Info("master node shutdown cleanly")
}
