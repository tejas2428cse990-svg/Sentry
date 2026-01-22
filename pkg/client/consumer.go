package client

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"github.com/shuv0id/strim/internal/partition"
)

// ConsumerConfig holds consumer-specific configuration
type ConsumerConfig struct {
	Topic          string
	PartitionIndex int
	StartOffset    uint64
	MaxBytes       uint64
}

// ConsumerClient represents a Kafka-like consumer for reading messages
type ConsumerClient struct {
	ctx    context.Context
	cancel context.CancelFunc
	conn   net.Conn
	config ConsumerConfig
}

// FetchResult contains the result of a fetch operation
type FetchResult struct {
	Messages []*partition.Message
	Error    error
}

// NewConsumer creates a new consumer client
func NewConsumer(ctx context.Context, addr string, cfg ConsumerConfig) (*ConsumerClient, error) {
	ctx, cancel := context.WithCancel(ctx)

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to dial broker: %v", err)
	}

	return &ConsumerClient{
		ctx:    ctx,
		cancel: cancel,
		conn:   conn,
		config: cfg,
	}, nil
}

// FetchMessages fetches messages from a topic partition starting at the specified offset
func (c *ConsumerClient) FetchMessages(offset uint64, maxBytes uint64) (*FetchResult, error) {
	// Create fetch request (for now, using a simple format)
	// In a real implementation, you'd use proper protocol buffers or similar
	req := &FetchRequest{
		Topic:          c.config.Topic,
		PartitionIndex: int32(c.config.PartitionIndex),
		Offset:         offset,
		MaxBytes:       maxBytes,
	}

	// Send fetch request
	if err := c.sendFetchRequest(req); err != nil {
		return nil, fmt.Errorf("failed to send fetch request: %v", err)
	}

	// Read response
	messages, err := c.readFetchResponse()
	if err != nil {
		return nil, fmt.Errorf("failed to read fetch response: %v", err)
	}

	return &FetchResult{
		Messages: messages,
		Error:    nil,
	}, nil
}

// FetchRequest represents a fetch request to the broker
type FetchRequest struct {
	Topic          string
	PartitionIndex int32
	Offset         uint64
	MaxBytes       uint64
}

// sendFetchRequest sends a fetch request to the broker
func (c *ConsumerClient) sendFetchRequest(req *FetchRequest) error {
	buf := &bytes.Buffer{}

	// Write topic
	if err := binary.Write(buf, binary.BigEndian, uint32(len(req.Topic))); err != nil {
		return err
	}
	if _, err := buf.WriteString(req.Topic); err != nil {
		return err
	}

	// Write partition index
	if err := binary.Write(buf, binary.BigEndian, req.PartitionIndex); err != nil {
		return err
	}

	// Write offset
	if err := binary.Write(buf, binary.BigEndian, req.Offset); err != nil {
		return err
	}

	// Write max bytes
	if err := binary.Write(buf, binary.BigEndian, req.MaxBytes); err != nil {
		return err
	}

	data := buf.Bytes()
	reqLen := uint32(len(data))

	// Create length-prefixed message
	lengthBuf := &bytes.Buffer{}
	if err := binary.Write(lengthBuf, binary.BigEndian, reqLen); err != nil {
		return err
	}

	// Send to broker
	_, err := c.conn.Write(append(lengthBuf.Bytes(), data...))
	return err
}

// readFetchResponse reads a fetch response from the broker
func (c *ConsumerClient) readFetchResponse() ([]*partition.Message, error) {
	lengthBuf := make([]byte, 4)
	if _, err := io.ReadFull(c.conn, lengthBuf); err != nil {
		return nil, err
	}

	length := binary.BigEndian.Uint32(lengthBuf)
	data := make([]byte, length)
	if _, err := io.ReadFull(c.conn, data); err != nil {
		return nil, err
	}

	// Parse messages from response
	// In a real implementation, this would properly deserialize the response
	messages := make([]*partition.Message, 0)
	return messages, nil
}

// Close closes the consumer connection
func (c *ConsumerClient) Close() error {
	c.cancel()
	return c.conn.Close()
}

// SubscribeAndConsume subscribes to a topic and consumes messages with automatic offset management
func (c *ConsumerClient) SubscribeAndConsume(handler func(*partition.Message) error) error {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	currentOffset := c.config.StartOffset

	for {
		select {
		case <-c.ctx.Done():
			return nil

		case <-ticker.C:
			result, err := c.FetchMessages(currentOffset, c.config.MaxBytes)
			if err != nil {
				log.Printf("[ERR] Error fetching messages: %v", err)
				continue
			}

			if result.Error != nil {
				log.Printf("[ERR] Fetch error: %v", result.Error)
				continue
			}

			for _, msg := range result.Messages {
				if err := handler(msg); err != nil {
					log.Printf("[ERR] Handler error for message at offset %d: %v", msg.Offset, err)
					continue
				}
				currentOffset = msg.Offset + 1
			}
		}
	}
}
