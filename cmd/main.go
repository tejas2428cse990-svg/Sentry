package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/shuv0id/strim/internal/broker"
	"github.com/shuv0id/strim/internal/config"
)

func main() {
	addr := flag.String("addr", ":9092", "Broker listen address")
	dataDir := flag.String("datadir", "./data", "Data directory for logs and indexes")
	brokerID := flag.String("id", "broker-1", "Unique broker ID")
	flag.Parse()

	// Create data directory if it doesn't exist
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("Failed to create data directory: %v", err)
	}

	// Initialize broker
	topicCfg := &config.TopicConfig{}
	brokerInstance := broker.NewBroker(*brokerID, *dataDir, topicCfg)
	log.Printf("[INFO] Broker %s initialized with data directory: %s", *brokerID, *dataDir)

	// Create server
	server := broker.NewServer(*addr, brokerInstance)
	if err := server.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
	log.Printf("[INFO] Broker listening on %s", server.Addr())

	// Run server with graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		log.Printf("[INFO] Received signal: %v", sig)
		cancel()
	}()

	// Start serving
	if err := server.Serve(ctx); err != nil && err.Error() != "context canceled" {
		log.Fatalf("Server error: %v", err)
	}

	log.Printf("[INFO] Broker %s shutdown gracefully", *brokerID)
}
