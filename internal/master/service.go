package master

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	pb "github.com/omniparser/api/proto/v1"
	"github.com/omniparser/pkg/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	workerRegistryKeyPrefix = "worker:status:"
	workerTTL               = 30 * time.Second
)

type WorkerState struct {
	ID            string   `json:"id"`
	Address       string   `json:"address"`
	ActiveSymbols []string `json:"active_symbols"`
	Load          int      `json:"load"` // number of pairs
	LastSeen      int64    `json:"last_seen"`
}

// Controller manages the workers.
type Controller struct {
	redisClient redis.Client
}

func NewController(rdb redis.Client) *Controller {
	return &Controller{
		redisClient: rdb,
	}
}

// AssignPair sends a command to a worker to start scraping and updates the registry in Redis.
func (c *Controller) AssignPair(ctx context.Context, workerID, workerAddr, symbol, provider string) error {
	// 1. Dial the Worker via gRPC
	conn, err := grpc.DialContext(ctx, workerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		return fmt.Errorf("failed to connect to worker: %w", err)
	}
	defer conn.Close()

	client := pb.NewWorkerServiceClient(conn)

	// 2. Send StartScraping command
	resp, err := client.StartScraping(ctx, &pb.StartScrapingRequest{
		Symbol:   symbol,
		Provider: provider,
	})
	if err != nil {
		return fmt.Errorf("grpc call failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("worker rejected pair: %s", resp.Message)
	}

	// 3. Update Redis status
	statusResp, err := client.GetStatus(ctx, &pb.GetStatusRequest{})
	if err != nil {
		slog.Warn("failed to get status after assigning pair", "worker", workerID, "error", err)
		return nil // We assigned it successfully, just couldn't scrape status
	}

	state := WorkerState{
		ID:            workerID,
		Address:       workerAddr,
		ActiveSymbols: statusResp.ActiveSymbols,
		Load:          len(statusResp.ActiveSymbols),
		LastSeen:      time.Now().Unix(),
	}

	stateBytes, _ := json.Marshal(state)
	err = c.redisClient.Set(ctx, workerRegistryKeyPrefix+workerID, string(stateBytes), workerTTL)
	if err != nil {
		slog.Error("failed to update worker state in redis", "worker", workerID, "error", err)
	} else {
		slog.Info("worker state updated in redis", "worker", workerID, "load", state.Load)
	}

	return nil
}

// GetWorkerState retrieves the latest known state of a worker from Redis.
func (c *Controller) GetWorkerState(ctx context.Context, workerID string) (*WorkerState, error) {
	data, err := c.redisClient.Get(ctx, workerRegistryKeyPrefix+workerID)
	if err != nil {
		return nil, fmt.Errorf("redis get failed (maybe expired): %w", err)
	}

	var state WorkerState
	if err := json.Unmarshal([]byte(data), &state); err != nil {
		return nil, fmt.Errorf("json unmarshal failed: %w", err)
	}

	return &state, nil
}
