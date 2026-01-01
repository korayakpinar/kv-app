package main

import (
	"flag"
	"fmt"
	"net/url"
	"strings"
)

// BroadcastMode defines the transaction broadcast method
type BroadcastMode string

const (
	BroadcastAsync  BroadcastMode = "async"  // Fire and forget
	BroadcastSync   BroadcastMode = "sync"   // Wait for mempool acceptance
	BroadcastCommit BroadcastMode = "commit" // Wait for block inclusion
)

// Config holds all benchmark configuration parameters
type Config struct {
	TotalTxs      int           // Total number of transactions to send
	Workers       int           // Number of parallel workers (goroutines)
	Endpoint      string        // CometBFT RPC endpoint
	Prefix        string        // Key prefix for collision prevention
	OutputFile    string        // JSON output file path
	BroadcastMode BroadcastMode // Transaction broadcast mode
	RateLimit     int           // Max transactions per second (0 = unlimited)
	UseRPC        bool          // Use custom RPC client
	RPCAddr       string        // Custom RPC server address
}

// DefaultConfig returns a Config with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		TotalTxs:      10000,
		Workers:       100,
		Endpoint:      "http://localhost:26657",
		Prefix:        "bench_",
		OutputFile:    "benchmark_results.json",
		BroadcastMode: BroadcastAsync,
		RateLimit:     0,
	}
}

// ParseFlags parses command line flags and returns a Config
func ParseFlags() (*Config, error) {
	cfg := DefaultConfig()

	var broadcastMode string

	flag.IntVar(&cfg.TotalTxs, "n", cfg.TotalTxs, "Total number of transactions to send")
	flag.IntVar(&cfg.Workers, "workers", cfg.Workers, "Number of parallel workers (goroutines)")
	flag.StringVar(&cfg.Endpoint, "endpoint", cfg.Endpoint, "CometBFT RPC endpoint URL")
	flag.StringVar(&cfg.Prefix, "prefix", cfg.Prefix, "Key prefix for collision prevention")
	flag.StringVar(&cfg.OutputFile, "output", cfg.OutputFile, "JSON output file path")
	flag.StringVar(&broadcastMode, "broadcast", string(cfg.BroadcastMode), "Broadcast mode: async, sync, or commit")
	flag.IntVar(&cfg.RateLimit, "rate", cfg.RateLimit, "Max transactions per second (0 = unlimited)")
	flag.BoolVar(&cfg.UseRPC, "rpc", false, "Use custom RPC client (replaces CometBFT HTTP)")
	flag.StringVar(&cfg.RPCAddr, "rpc-addr", "127.0.0.1:8080", "Custom RPC server address (host:port)")

	flag.Parse()

	// Parse broadcast mode
	switch strings.ToLower(broadcastMode) {
	case "async":
		cfg.BroadcastMode = BroadcastAsync
	case "sync":
		cfg.BroadcastMode = BroadcastSync
	case "commit":
		cfg.BroadcastMode = BroadcastCommit
	default:
		return nil, fmt.Errorf("invalid broadcast mode: %s (use async, sync, or commit)", broadcastMode)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if c.TotalTxs <= 0 {
		return fmt.Errorf("total transactions must be positive, got %d", c.TotalTxs)
	}

	if c.Workers <= 0 {
		return fmt.Errorf("workers must be positive, got %d", c.Workers)
	}

	if c.Workers > c.TotalTxs {
		c.Workers = c.TotalTxs
	}

	if _, err := url.Parse(c.Endpoint); err != nil {
		return fmt.Errorf("invalid endpoint URL: %w", err)
	}

	if c.Prefix == "" {
		return fmt.Errorf("prefix cannot be empty")
	}

	if c.OutputFile == "" {
		return fmt.Errorf("output file cannot be empty")
	}

	if c.RateLimit < 0 {
		return fmt.Errorf("rate limit cannot be negative")
	}

	return nil
}

// BroadcastURL returns the full URL for the configured broadcast endpoint
func (c *Config) BroadcastURL() string {
	switch c.BroadcastMode {
	case BroadcastSync:
		return fmt.Sprintf("%s/broadcast_tx_sync", c.Endpoint)
	case BroadcastCommit:
		return fmt.Sprintf("%s/broadcast_tx_commit", c.Endpoint)
	default:
		return fmt.Sprintf("%s/broadcast_tx_async", c.Endpoint)
	}
}

// StatusURL returns the full URL for status endpoint
func (c *Config) StatusURL() string {
	return fmt.Sprintf("%s/status", c.Endpoint)
}

// BlockURL returns the full URL for block endpoint with given height
func (c *Config) BlockURL(height int64) string {
	return fmt.Sprintf("%s/block?height=%d", c.Endpoint, height)
}
