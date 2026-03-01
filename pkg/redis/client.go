package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Client defines the interface for our Redis operations, ensuring testability.
type Client interface {
	Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error
	Get(ctx context.Context, key string) (string, error)
	// Allow checks if the given key has exceeded the rate limit (limit requests per window).
	Allow(ctx context.Context, key string, limit int, window time.Duration) (bool, error)
	Close() error
}

// redisClient implements the Client interface.
type redisClient struct {
	rdb *redis.Client
}

// NewClient initializes a new connected Redis client.
func NewClient(addr, password string, db int) (Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password, // no password set
		DB:       db,       // use default DB
	})

	// Ping to verify connection immediately
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to ping redis: %w", err)
	}

	return &redisClient{
		rdb: rdb,
	}, nil
}

// Set stores a key-value pair in Redis with an optional expiration time.
func (c *redisClient) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	return c.rdb.Set(ctx, key, value, expiration).Err()
}

// Get retrieves a string value from Redis by key.
func (c *redisClient) Get(ctx context.Context, key string) (string, error) {
	return c.rdb.Get(ctx, key).Result()
}

// Allow implements a basic sliding window/fixed window rate limiter using Redis INCR and EXPIRE.
// Returns true if the operation is allowed (under the limit).
func (c *redisClient) Allow(ctx context.Context, key string, limit int, window time.Duration) (bool, error) {
	// A basic fixed-window counter for rate limiting string keys
	pipe := c.rdb.TxPipeline()
	incrReq := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, window) // Reset the window TTL if we touched it
	
	_, err := pipe.Exec(ctx)
	if err != nil {
		return false, fmt.Errorf("pipeline exec failed: %w", err)
	}

	count := incrReq.Val()
	
	return count <= int64(limit), nil
}

// Close terminates the Redis connection.
func (c *redisClient) Close() error {
	return c.rdb.Close()
}
