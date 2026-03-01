package kafka

import (
	"context"

	kafkago "github.com/segmentio/kafka-go"
)

// Producer is the interface for producing messages to a Kafka topic.
// Using an interface allows us to easily mock the producer in unit tests.
type Producer interface {
	WriteMessages(ctx context.Context, messages ...kafkago.Message) error
	Close() error
}

// Client implements the Producer interface using segmentio/kafka-go.
type Client struct {
	writer *kafkago.Writer
}

// NewProducer creates a new Kafka producer client.
func NewProducer(brokers []string, topic string) (*Client, error) {
	writer := &kafkago.Writer{
		Addr:     kafkago.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafkago.LeastBytes{},
		// RequiredAcks: kafkago.RequireAll,  // Wait for all ISR to acknowledge
		// Async: false,                      // Wait for ACKs
	}

	return &Client{
		writer: writer,
	}, nil
}

// WriteMessages writes one or more messages to the configured Kafka topic.
func (c *Client) WriteMessages(ctx context.Context, messages ...kafkago.Message) error {
	return c.writer.WriteMessages(ctx, messages...)
}

// Close gracefully closes the Kafka writer.
func (c *Client) Close() error {
	return c.writer.Close()
}
