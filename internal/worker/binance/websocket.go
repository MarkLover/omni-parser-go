package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/bytedance/sonic"
	"github.com/gorilla/websocket"
	"github.com/omniparser/internal/models"
	"github.com/omniparser/pkg/kafka"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	baseURL           = "wss://stream.binance.com:9443/ws"
	providerName      = "binance"
	reconnectInterval = 5 * time.Second
	pingPeriod        = 3 * time.Minute
)

// DepthUpdate represents the partial order book stream from Binance (@depth5)
type DepthUpdate struct {
	LastUpdateID int64      `json:"lastUpdateId"`
	Bids         [][]string `json:"bids"`
	Asks         [][]string `json:"asks"`
}

// Client implements models.Provider for Binance
type Client struct {
	mu             sync.Mutex
	conn           *websocket.Conn
	symbols        map[string]context.CancelFunc
	kafkaProducer  kafka.Producer
	ctx            context.Context
	cancel         context.CancelFunc
}

func NewClient(ctx context.Context, kafkaProducer kafka.Producer) *Client {
	ctx, cancel := context.WithCancel(ctx)
	return &Client{
		symbols:       make(map[string]context.CancelFunc),
		kafkaProducer: kafkaProducer,
		ctx:           ctx,
		cancel:        cancel,
	}
}

// Connect isn't strictly needed globally for Binance WS as we connect per symbol,
// but to satisfy models.Provider we just do a no-op or initialize.
func (c *Client) Connect() error {
	return nil
}

// Subscribe starts a new WebSocket connection for each symbol
func (c *Client) Subscribe(symbols []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, sym := range symbols {
		symbol := strings.ToLower(sym)
		if _, exists := c.symbols[symbol]; exists {
			continue // Already subscribed
		}

		ctx, cancel := context.WithCancel(c.ctx)
		c.symbols[symbol] = cancel

		go c.runStream(ctx, symbol)
	}

	return nil
}

// runStream manages the connection and auto-reconnection for a symbol
func (c *Client) runStream(ctx context.Context, symbol string) {
	streamURL := fmt.Sprintf("%s/%s@depth5@100ms", baseURL, symbol)

	for {
		select {
		case <-ctx.Done():
			slog.Info("context canceled, stopping stream", "symbol", symbol)
			return
		default:
			err := c.connectAndListen(ctx, streamURL, symbol)
			if err != nil {
				slog.Error("websocket error, reconnecting...", "symbol", symbol, "error", err)
			}
			
			select {
			case <-ctx.Done():
				return
			case <-time.After(reconnectInterval):
				// Backoff and reconnect
			}
		}
	}
}

// connectAndListen dials the WS, handles ping/pong, reads messages, and sends to Kafka
func (c *Client) connectAndListen(ctx context.Context, wsURL string, symbol string) error {
	dialer := websocket.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	slog.Info("connected to binance ws", "symbol", symbol)

	// Keep-alive setup
	conn.SetReadDeadline(time.Now().Add(pingPeriod))
	conn.SetPingHandler(func(appData string) error {
		conn.SetReadDeadline(time.Now().Add(pingPeriod))
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(10*time.Second))
	})

	for {
		select {
		case <-ctx.Done():
			// Close connection gracefully
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return nil
		default:
			conn.SetReadDeadline(time.Now().Add(pingPeriod))
			_, message, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					return fmt.Errorf("read message: %w", err)
				}
				return err
			}

			// Process message
			c.processMessage(ctx, symbol, message)
		}
	}
}

func (c *Client) processMessage(ctx context.Context, symbol string, payload []byte) {
	var update DepthUpdate
	
	// Fast JSON parsing using sonic
	if err := sonic.Unmarshal(payload, &update); err != nil {
		slog.Error("failed to decode binance depth update", "error", err, "payload", string(payload))
		return
	}

	// Safety check
	if len(update.Bids) == 0 || len(update.Asks) == 0 {
		return
	}

	// We take the top of the book (index 0)
	bestBid := update.Bids[0]
	bestAsk := update.Asks[0]

	data := models.MarketData{
		Symbol:       strings.ToUpper(symbol),
		Provider:     providerName,
		Timestamp:    time.Now().UnixMilli(), // depth5 stream doesn't give event time
		LastPrice:    "", // depth5 does not include last trade price
		BestBidPrice: bestBid[0],
		BestBidQty:   bestBid[1],
		BestAskPrice: bestAsk[0],
		BestAskQty:   bestAsk[1],
	}

	// Serialize to send to Kafka (standard json or sonic)
	msgBytes, err := sonic.Marshal(data)
	if err != nil {
		slog.Error("failed to marshal market data", "error", err)
		return
	}

	// Send to Kafka
	err = c.kafkaProducer.WriteMessages(ctx, kafkago.Message{
		Key:   []byte(data.Symbol),
		Value: msgBytes,
	})
	
	if err != nil {
		slog.Error("failed to write to kafka", "error", err)
	}
}

// Unsubscribe stops streaming for specific symbols
func (c *Client) Unsubscribe(symbols []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, sym := range symbols {
		symbol := strings.ToLower(sym)
		if cancel, exists := c.symbols[symbol]; exists {
			cancel()
			delete(c.symbols, symbol)
			slog.Info("unsubscribed from binance ws", "symbol", symbol)
		}
	}
	return nil
}

// Close fully stops all streams
func (c *Client) Close() error {
	c.cancel()
	return nil
}
