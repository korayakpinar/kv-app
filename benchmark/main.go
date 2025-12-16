package main

import (
	"fmt"
	"os"
)

func main() {
	// Parse CLI flags
	config, err := ParseFlags()
	if err != nil {
		fmt.Fprintf(os.Stderr, "❌ Configuration error: %v\n", err)
		os.Exit(1)
	}

	// Print banner
	printBanner()

	// Initialize components
	metrics := NewMetrics()
	analyzer := NewBlockAnalyzer(config)
	reporter := NewReporter(config)

	// Get starting block height before benchmark
	fmt.Println("📊 Getting current block height...")
	startHeight, err := analyzer.GetCurrentHeight()
	if err != nil {
		fmt.Fprintf(os.Stderr, "❌ Failed to get current block height: %v\n", err)
		fmt.Fprintf(os.Stderr, "   Make sure CometBFT node is running at %s\n", config.Endpoint)
		os.Exit(1)
	}
	fmt.Printf("📦 Starting from block height: %d\n\n", startHeight)

	// Run the benchmark
	if err := RunBenchmark(config, metrics); err != nil {
		fmt.Fprintf(os.Stderr, "❌ Benchmark error: %v\n", err)
		os.Exit(1)
	}

	// Analyze blockchain for chain TPS
	fmt.Println()
	chainMetrics, err := analyzer.Analyze(startHeight)
	if err != nil {
		fmt.Fprintf(os.Stderr, "⚠️  Warning: Failed to analyze chain metrics: %v\n", err)
		// Continue without chain metrics
	}

	// Print terminal results
	reporter.PrintTerminal(metrics, chainMetrics)

	// Save JSON results
	if err := reporter.SaveJSON(metrics, chainMetrics); err != nil {
		fmt.Fprintf(os.Stderr, "⚠️  Warning: Failed to save JSON results: %v\n", err)
	}
}

func printBanner() {
	banner := `
   ____                     _   ____  _____ _____   ____                  _     
  / ___|___  _ __ ___   ___| |_| __ )|  ___|_   _| | __ )  ___ _ __   ___| |__  
 | |   / _ \| '_ ' _ \ / _ \ __|  _ \| |_    | |   |  _ \ / _ \ '_ \ / __| '_ \ 
 | |__| (_) | | | | | |  __/ |_| |_) |  _|   | |   | |_) |  __/ | | | (__| | | |
  \____\___/|_| |_| |_|\___|\__|____/|_|     |_|   |____/ \___|_| |_|\___|_| |_|
                                                                                 
                         KVStore Benchmark Tool v1.0
`
	fmt.Println(banner)
}
