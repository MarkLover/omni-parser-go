package models

// MarketData represents the standardized order book update streamed to Kafka.
// Matches the protobuf definition for seamless serialization when needed.
type MarketData struct {
	Symbol       string `json:"symbol"`
	Provider     string `json:"provider"`
	Timestamp    int64  `json:"timestamp"` // internal ms timestamp
	LastPrice    string `json:"last_price"`
	BestBidPrice string `json:"best_bid_price"`
	BestBidQty   string `json:"best_bid_qty"`
	BestAskPrice string `json:"best_ask_price"`
	BestAskQty   string `json:"best_ask_qty"`
}

// Provider defines the interface any exchange connector must implement
type Provider interface {
	// Connect establishes the connection to the exchange's WebSocket
	Connect() error
	// Subscribe starts streaming market data for the given symbols
	Subscribe(symbols []string) error
	// Unsubscribe stops streaming
	Unsubscribe(symbols []string) error
	// Close gracefully tears down the connection
	Close() error
}
