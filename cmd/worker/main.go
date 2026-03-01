package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/omniparser/api/proto/v1"
	"github.com/omniparser/internal/models"
	"github.com/omniparser/internal/worker"
	"github.com/omniparser/internal/worker/binance"
	"github.com/omniparser/pkg/kafka"
	"google.golang.org/grpc"
)

func main() {
	// Configure JSON logging for production
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
	
	slog.Info("starting worker node")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Initialize Infrastructure
	kafkaBrokers := []string{"localhost:9092", "localhost:29092"} // Using defaults from docker-compose
	kafkaTopic := "market.data.raw"
	
	kafkaProd, err := kafka.NewProducer(kafkaBrokers, kafkaTopic)
	if err != nil {
		slog.Error("failed to connect to kafka", "error", err)
		os.Exit(1)
	}

	// 2. Initialize Providers Map
	providers := map[string]models.Provider{
		"binance": binance.NewClient(ctx, kafkaProd),
	}

	for name, p := range providers {
		if err := p.Connect(); err != nil {
			slog.Error("failed to connect provider", "name", name, "error", err)
		}
	}

	// 3. Start gRPC Server
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		slog.Error("failed to listen", "error", err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer()
	workerSvc := worker.NewServer(providers)
	pb.RegisterWorkerServiceServer(grpcServer, workerSvc)

	go func() {
		slog.Info("gRPC server listening", "addr", lis.Addr().String())
		if err := grpcServer.Serve(lis); err != nil {
			slog.Error("grpc serve error", "error", err)
		}
	}()

	// 4. Graceful Shutdown Hook
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	
	<-c // Block until signal is received
	slog.Info("SIGTERM received, initiating graceful shutdown...")

	// Cancel the context to stop all ongoing WebSocket streams
	cancel()

	// Wait a brief moment to allow in-flight events to finish processing
	time.Sleep(1 * time.Second)

	// Close providers explicitly
	for name, p := range providers {
		if err := p.Close(); err != nil {
			slog.Error("error closing provider", "name", name, "error", err)
		}
	}

	// Close Kafka Producer to flush any remaining messages
	if err := kafkaProd.Close(); err != nil {
		slog.Error("error closing kafka producer", "error", err)
	}

	// Stop gRPC Server gracefully
	grpcServer.GracefulStop()
	
	slog.Info("worker node shutdown cleanly")
}
