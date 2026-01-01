package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/fatih/color"
)

// BenchmarkResults holds all benchmark results for JSON export
type BenchmarkResults struct {
	Timestamp    time.Time     `json:"timestamp"`
	Config       ConfigJSON    `json:"config"`
	ToolMetrics  ToolJSON      `json:"tool_metrics"`
	ChainMetrics *ChainMetrics `json:"chain_metrics,omitempty"`
}

// ConfigJSON is the JSON representation of Config
type ConfigJSON struct {
	TotalTxs      int    `json:"total_txs"`
	Workers       int    `json:"workers"`
	Endpoint      string `json:"endpoint"`
	Prefix        string `json:"prefix"`
	OutputFile    string `json:"output_file"`
	BroadcastMode string `json:"broadcast_mode"`
	RateLimit     int    `json:"rate_limit"`
}

// ToolJSON is the JSON representation of tool metrics
type ToolJSON struct {
	DurationMs   int64   `json:"duration_ms"`
	TotalSent    int64   `json:"total_sent"`
	TotalSuccess int64   `json:"total_success"`
	TotalFailed  int64   `json:"total_failed"`
	ToolTPS      float64 `json:"tool_tps"`
	SuccessRate  float64 `json:"success_rate"`
	LatencyP50Ms float64 `json:"latency_p50_ms"`
	LatencyP95Ms float64 `json:"latency_p95_ms"`
	LatencyP99Ms float64 `json:"latency_p99_ms"`
}

// Reporter handles output formatting
type Reporter struct {
	config *Config
}

// NewReporter creates a new Reporter
func NewReporter(config *Config) *Reporter {
	return &Reporter{config: config}
}

// PrintTerminal prints formatted results to terminal
func (r *Reporter) PrintTerminal(metrics *Metrics, chainMetrics *ChainMetrics) {
	width := 60

	// Colors
	cyan := color.New(color.FgCyan, color.Bold)
	green := color.New(color.FgGreen)
	yellow := color.New(color.FgYellow)
	white := color.New(color.FgWhite, color.Bold)
	red := color.New(color.FgRed)
	magenta := color.New(color.FgMagenta)

	fmt.Println()
	cyan.Println(r.boxLine("═", width))
	cyan.Println(r.boxTitle("CometBFT KVStore Benchmark Results", width))
	cyan.Println(r.boxLine("═", width))

	// Configuration section
	white.Println(r.boxSection("Configuration", width))
	green.Printf("  Total Transactions: %s\n", r.formatNumber(int64(r.config.TotalTxs)))
	green.Printf("  Workers: %d\n", r.config.Workers)
	green.Printf("  Endpoint: %s\n", r.config.Endpoint)
	green.Printf("  Broadcast Mode: %s\n", r.config.BroadcastMode)
	if r.config.RateLimit > 0 {
		green.Printf("  Rate Limit: %d tx/s\n", r.config.RateLimit)
	}

	cyan.Println(r.boxLine("─", width))

	// Tool Performance section
	white.Println(r.boxSection("Tool Performance", width))
	yellow.Printf("  Duration: %.2fs\n", metrics.Duration().Seconds())
	yellow.Printf("  Sent: %s | Success: %s | Failed: %s\n",
		r.formatNumber(metrics.GetSent()),
		r.formatNumber(metrics.GetSuccess()),
		r.formatNumber(metrics.GetFailed()))
	yellow.Printf("  Tool TPS: %.2f tx/s\n", metrics.ToolTPS())
	yellow.Printf("  Success Rate: %.2f%%\n", metrics.SuccessRate())
	yellow.Printf("  Latency p50: %.2fms | p95: %.2fms | p99: %.2fms\n",
		float64(metrics.P50().Microseconds())/1000.0,
		float64(metrics.P95().Microseconds())/1000.0,
		float64(metrics.P99().Microseconds())/1000.0)

	cyan.Println(r.boxLine("─", width))

	// Chain Performance section
	white.Println(r.boxSection("Chain Performance", width))
	if chainMetrics != nil && chainMetrics.TotalTxs > 0 {
		green.Printf("  First TX Block: #%d (%s)\n",
			chainMetrics.FirstTxBlock,
			chainMetrics.FirstBlockTime.Format("2006-01-02 15:04:05.000"))
		green.Printf("  Last TX Block: #%d (%s)\n",
			chainMetrics.LastTxBlock,
			chainMetrics.LastBlockTime.Format("2006-01-02 15:04:05.000"))
		green.Printf("  Total Duration: %.3fs\n", chainMetrics.TotalDuration)
		green.Printf("  Avg Block Time: %.3fs\n", chainMetrics.AvgBlockTime)
		green.Printf("  Total Blocks with TXs: %d\n", chainMetrics.TotalBlocks)
		green.Printf("  Total TXs in Blocks: %s\n", r.formatNumber(chainMetrics.TotalTxs))
		green.Printf("  Chain TPS: %.2f tx/s\n", chainMetrics.ChainTPS)

		// Block details
		if len(chainMetrics.BlockDetails) > 0 {
			cyan.Println(r.boxLine("─", width))
			white.Println(r.boxSection("Block Details", width))
			for _, block := range chainMetrics.BlockDetails {
				magenta.Printf("  Block #%d: %d txs @ %s",
					block.Height,
					block.TxCount,
					block.Timestamp.Format("15:04:05.000"))
				if block.TimeSincePrev > 0 {
					magenta.Printf(" (+%.3fs)", block.TimeSincePrev)
				}
				fmt.Println()
			}
		}
	} else {
		red.Println("  No transactions found in blocks")
		red.Println("  (Check if the chain is running properly)")
	}

	cyan.Println(r.boxLine("═", width))
	fmt.Println()
}

// SaveJSON saves results to a JSON file
func (r *Reporter) SaveJSON(metrics *Metrics, chainMetrics *ChainMetrics) error {
	results := BenchmarkResults{
		Timestamp: time.Now(),
		Config: ConfigJSON{
			TotalTxs:      r.config.TotalTxs,
			Workers:       r.config.Workers,
			Endpoint:      r.config.Endpoint,
			Prefix:        r.config.Prefix,
			OutputFile:    r.config.OutputFile,
			BroadcastMode: string(r.config.BroadcastMode),
			RateLimit:     r.config.RateLimit,
		},
		ToolMetrics: ToolJSON{
			DurationMs:   metrics.Duration().Milliseconds(),
			TotalSent:    metrics.GetSent(),
			TotalSuccess: metrics.GetSuccess(),
			TotalFailed:  metrics.GetFailed(),
			ToolTPS:      metrics.ToolTPS(),
			SuccessRate:  metrics.SuccessRate(),
			LatencyP50Ms: float64(metrics.P50().Microseconds()) / 1000.0,
			LatencyP95Ms: float64(metrics.P95().Microseconds()) / 1000.0,
			LatencyP99Ms: float64(metrics.P99().Microseconds()) / 1000.0,
		},
		ChainMetrics: chainMetrics,
	}

	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal results: %w", err)
	}

	if err := os.WriteFile(r.config.OutputFile, data, 0644); err != nil {
		return fmt.Errorf("failed to write results file: %w", err)
	}

	fmt.Printf("📁 Results saved to: %s\n", r.config.OutputFile)
	return nil
}

// Helper functions for box drawing
func (r *Reporter) boxLine(char string, width int) string {
	return strings.Repeat(char, width)
}

func (r *Reporter) boxTitle(title string, width int) string {
	padding := (width - len(title) - 2) / 2
	return strings.Repeat(" ", padding) + title + strings.Repeat(" ", width-padding-len(title))
}

func (r *Reporter) boxSection(title string, width int) string {
	return " " + title
}

func (r *Reporter) formatNumber(n int64) string {
	str := fmt.Sprintf("%d", n)
	if len(str) <= 3 {
		return str
	}

	var result strings.Builder
	for i, c := range str {
		if i > 0 && (len(str)-i)%3 == 0 {
			result.WriteRune(',')
		}
		result.WriteRune(c)
	}
	return result.String()
}
