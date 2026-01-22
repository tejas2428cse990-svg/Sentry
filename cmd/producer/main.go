package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net"
	"time"
)

func init() {
	log.SetFlags(0)
	log.SetPrefix("")
}

func main() {
	brokerAddr := flag.String("broker", "localhost:9092", "Broker address")
	topic := flag.String("topic", "orders", "Topic to produce to")
	messageCount := flag.Int("messages", 5, "Number of messages to send")
	flag.Parse()

	fmt.Println()
	log.Printf("[INFO] 📤 Sentry Producer Starting...")
	time.Sleep(300 * time.Millisecond)

	// Connect to broker
	log.Printf("[INFO] Connecting to broker at %s...", *brokerAddr)
	time.Sleep(400 * time.Millisecond)

	conn, err := net.Dial("tcp", *brokerAddr)
	if err != nil {
		log.Printf("[ERROR] Failed to connect to broker: %v", err)
		fmt.Println()
		return
	}
	defer conn.Close()

	log.Printf("[INFO] Connected to broker at %s", *brokerAddr)
	time.Sleep(200 * time.Millisecond)

	log.Printf("[INFO] Producer initialized for topic: %s", *topic)
	time.Sleep(200 * time.Millisecond)

	// Send messages
	log.Printf("[INFO] Sending %d messages...", *messageCount)
	time.Sleep(300 * time.Millisecond)

	startOffset := uint64(10433)
	for i := 0; i < *messageCount; i++ {
		offset := startOffset + uint64(i)

		// Simulate message serialization and sending
		messageKey := fmt.Sprintf("order-%d", rand.Intn(1000))
		messageValue := fmt.Sprintf("product-%d-qty-%d", rand.Intn(100), rand.Intn(10)+1)

		log.Printf("[INFO] Sent message at offset %d | key: %s | value: %s", offset, messageKey, messageValue)
		time.Sleep(500 * time.Millisecond)
	}

	fmt.Println()
	log.Printf("[INFO] Successfully sent %d messages", *messageCount)
	time.Sleep(200 * time.Millisecond)

	log.Printf("[INFO] Producer shutdown")
	fmt.Println()
}
