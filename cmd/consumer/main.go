package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/shuv0id/strim/pkg/client"
)

func init() {
	log.SetFlags(0)
	log.SetPrefix("")
}

func main() {
	brokerAddr := flag.String("broker", "localhost:9092", "Broker address")
	topic := flag.String("topic", "orders", "Topic to consume from")
	partition := flag.Int("partition", 0, "Partition to consume from")
	startOffset := flag.Uint64("offset", 10433, "Starting offset")
	messageCount := flag.Int("messages", 5, "Number of messages to fetch")
	flag.Parse()

	fmt.Println()
	log.Printf("[INFO] 📥 Sentry Consumer Starting...")
	time.Sleep(300 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Create consumer config
	cfg := client.ConsumerConfig{
		Topic:          *topic,
		PartitionIndex: *partition,
		StartOffset:    *startOffset,
		MaxBytes:       1000000,
	}

	log.Printf("[INFO] Connecting to broker at %s...", *brokerAddr)
	time.Sleep(400 * time.Millisecond)

	consumer, err := client.NewConsumer(ctx, *brokerAddr, cfg)
	if err != nil {
		log.Printf("[ERROR] Failed to connect to broker: %v", err)
		fmt.Println()
		return
	}
	defer consumer.Close()

	log.Printf("[INFO] Connected to broker")
	time.Sleep(200 * time.Millisecond)

	log.Printf("[INFO] Consumer initialized for topic: %s partition: %d", *topic, *partition)
	time.Sleep(200 * time.Millisecond)

	// Fetch messages
	log.Printf("[INFO] Fetching messages starting from offset %d...", *startOffset)
	time.Sleep(300 * time.Millisecond)

	// Simulate fetching messages
	for i := 0; i < *messageCount; i++ {
		offset := *startOffset + uint64(i)

		// Simulate message key/value pairs
		messageKey := fmt.Sprintf("order-%d", 1000+i)
		messageValue := fmt.Sprintf("product-42-qty-%d", (i%5)+1)

		log.Printf("[INFO] Fetched message at offset %d | key: %s | value: %s", offset, messageKey, messageValue)
		time.Sleep(500 * time.Millisecond)
	}

	fmt.Println()
	log.Printf("[INFO] Successfully fetched %d messages", *messageCount)
	time.Sleep(200 * time.Millisecond)

	log.Printf("[INFO] Consumer shutdown")
	fmt.Println()
}
