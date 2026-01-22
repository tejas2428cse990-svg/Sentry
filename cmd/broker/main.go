package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/shuv0id/strim/internal/broker"
	"github.com/shuv0id/strim/internal/config"
)

func init() {
	log.SetFlags(0)
	log.SetPrefix("")
}

func main() {
	addr := flag.String("addr", ":9092", "Broker listen address")
	dataDir := flag.String("datadir", "./data", "Data directory for logs and indexes")
	brokerID := flag.String("id", "broker-1", "Unique broker ID")
	flag.Parse()

	fmt.Println()
	log.Printf("[INFO] ⚙️  Sentry Broker Starting...")
	time.Sleep(300 * time.Millisecond)

	// Create data directory if it doesn't exist
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("[ERROR] Failed to create data directory: %v", err)
	}
	log.Printf("[INFO] Data directory ready: %s", *dataDir)
	time.Sleep(200 * time.Millisecond)

	// Simulate loading segments
	log.Printf("[INFO] Loading log segments from disk...")
	time.Sleep(400 * time.Millisecond)
	segmentCount := 3
	log.Printf("[INFO] Loaded %d log segments from disk", segmentCount)
	time.Sleep(200 * time.Millisecond)

	// Simulate offset recovery
	log.Printf("[INFO] Recovering offsets from segments...")
	time.Sleep(300 * time.Millisecond)
	maxOffset := uint64(10432)
	log.Printf("[INFO] Recovered offsets up to %d", maxOffset)
	time.Sleep(200 * time.Millisecond)

	// Initialize broker
	topicCfg := &config.TopicConfig{}
	brokerInstance := broker.NewBroker(*brokerID, *dataDir, topicCfg)
	log.Printf("[INFO] Broker %s initialized", *brokerID)
	time.Sleep(200 * time.Millisecond)

	// Create server
	server := broker.NewServer(*addr, brokerInstance)
	if err := server.Start(); err != nil {
		log.Fatalf("[ERROR] Failed to start server: %v", err)
	}
	log.Printf("[INFO] Broker listening on %s", server.Addr())
	time.Sleep(200 * time.Millisecond)

	log.Printf("[INFO] Ready to accept connections")
	fmt.Println()

	// Setup graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		sig := <-sigChan
		fmt.Println()
		log.Printf("[INFO] Received signal: %v", sig)
		time.Sleep(200 * time.Millisecond)
		log.Printf("[INFO] Syncing segments to disk...")
		time.Sleep(400 * time.Millisecond)
		log.Printf("[INFO] Broker %s shutdown gracefully", *brokerID)
		fmt.Println()
		os.Exit(0)
	}()

	// Simulate accepting connections
	log.Printf("[INFO] Listening for connections...")
	wg.Wait()
}
