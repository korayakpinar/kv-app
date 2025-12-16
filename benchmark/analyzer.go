package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// BlockAnalyzer analyzes blockchain blocks to calculate chain TPS
type BlockAnalyzer struct {
	config *Config
	client *http.Client
}

// BlockDetail holds information about a single block
type BlockDetail struct {
	Height        int64     `json:"height"`
	Timestamp     time.Time `json:"timestamp"`
	TxCount       int       `json:"tx_count"`
	TimeSincePrev float64   `json:"time_since_prev_seconds,omitempty"` // Seconds since previous block
}

// ChainMetrics holds the results of blockchain analysis
type ChainMetrics struct {
	StartHeight    int64         `json:"start_height"`
	EndHeight      int64         `json:"end_height"`
	FirstTxBlock   int64         `json:"first_tx_block"`
	LastTxBlock    int64         `json:"last_tx_block"`
	FirstBlockTime time.Time     `json:"first_block_time"`
	LastBlockTime  time.Time     `json:"last_block_time"`
	TotalTxs       int64         `json:"total_txs"`
	TotalBlocks    int64         `json:"total_blocks"`
	ChainTPS       float64       `json:"chain_tps"`
	BlockDetails   []BlockDetail `json:"block_details"`
	AvgBlockTime   float64       `json:"avg_block_time_seconds"`
	TotalDuration  float64       `json:"total_duration_seconds"`
}

// StatusResponse represents the /status endpoint response
type StatusResponse struct {
	Result struct {
		SyncInfo struct {
			LatestBlockHeight string `json:"latest_block_height"`
		} `json:"sync_info"`
	} `json:"result"`
}

// BlockResponse represents the /block endpoint response
type BlockResponse struct {
	Result struct {
		Block struct {
			Header struct {
				Height string    `json:"height"`
				Time   time.Time `json:"time"`
			} `json:"header"`
			Data struct {
				Txs []string `json:"txs"`
			} `json:"data"`
		} `json:"block"`
	} `json:"result"`
}

// NewBlockAnalyzer creates a new BlockAnalyzer
func NewBlockAnalyzer(config *Config) *BlockAnalyzer {
	return &BlockAnalyzer{
		config: config,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// GetCurrentHeight fetches the current blockchain height
func (a *BlockAnalyzer) GetCurrentHeight() (int64, error) {
	resp, err := a.client.Get(a.config.StatusURL())
	if err != nil {
		return 0, fmt.Errorf("failed to get status: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("failed to read response: %w", err)
	}

	var status StatusResponse
	if err := json.Unmarshal(body, &status); err != nil {
		return 0, fmt.Errorf("failed to parse status: %w", err)
	}

	var height int64
	fmt.Sscanf(status.Result.SyncInfo.LatestBlockHeight, "%d", &height)
	return height, nil
}

// GetBlock fetches a block at the given height
func (a *BlockAnalyzer) GetBlock(height int64) (*BlockResponse, error) {
	resp, err := a.client.Get(a.config.BlockURL(height))
	if err != nil {
		return nil, fmt.Errorf("failed to get block %d: %w", height, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read block response: %w", err)
	}

	var block BlockResponse
	if err := json.Unmarshal(body, &block); err != nil {
		return nil, fmt.Errorf("failed to parse block: %w", err)
	}

	return &block, nil
}

// WaitForBlocks waits until the specified number of new blocks are produced
func (a *BlockAnalyzer) WaitForBlocks(startHeight int64, numBlocks int) error {
	targetHeight := startHeight + int64(numBlocks)
	maxWait := time.Duration(numBlocks*5) * time.Second // 5 seconds per block max

	timeout := time.After(maxWait)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			return fmt.Errorf("timeout waiting for blocks")
		case <-ticker.C:
			currentHeight, err := a.GetCurrentHeight()
			if err != nil {
				continue // Retry on error
			}
			if currentHeight >= targetHeight {
				return nil
			}
		}
	}
}

// WaitForEmptyBlocks waits until we see blocks with no transactions
// This indicates all benchmark transactions have been processed
func (a *BlockAnalyzer) WaitForEmptyBlocks(startHeight int64, numEmptyBlocks int) (int64, error) {
	maxWait := 60 * time.Second
	timeout := time.After(maxWait)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	lastCheckedHeight := startHeight
	emptyCount := 0

	for {
		select {
		case <-timeout:
			// Return what we have even on timeout
			currentHeight, _ := a.GetCurrentHeight()
			return currentHeight, nil
		case <-ticker.C:
			currentHeight, err := a.GetCurrentHeight()
			if err != nil {
				continue
			}

			// Check new blocks
			for h := lastCheckedHeight + 1; h <= currentHeight; h++ {
				block, err := a.GetBlock(h)
				if err != nil {
					continue
				}

				if len(block.Result.Block.Data.Txs) == 0 {
					emptyCount++
					if emptyCount >= numEmptyBlocks {
						return currentHeight, nil
					}
				} else {
					emptyCount = 0 // Reset counter if we see a block with txs
				}
			}
			lastCheckedHeight = currentHeight
		}
	}
}

// Analyze analyzes blocks from startHeight to find benchmark transactions
func (a *BlockAnalyzer) Analyze(startHeight int64) (*ChainMetrics, error) {
	// Wait for transactions to be included in blocks
	fmt.Println("⏳ Waiting for transactions to be included in blocks...")

	// Wait for 2 empty blocks to ensure all txs are processed
	endHeight, err := a.WaitForEmptyBlocks(startHeight, 2)
	if err != nil {
		return nil, err
	}

	metrics := &ChainMetrics{
		StartHeight:  startHeight,
		EndHeight:    endHeight,
		BlockDetails: make([]BlockDetail, 0),
	}

	var totalTxs int64
	var firstTxBlock, lastTxBlock int64
	var firstBlockTime, lastBlockTime time.Time
	var prevBlockTime time.Time

	fmt.Printf("📊 Analyzing blocks %d to %d...\n", startHeight+1, endHeight)

	for h := startHeight + 1; h <= endHeight; h++ {
		block, err := a.GetBlock(h)
		if err != nil {
			continue // Skip blocks that can't be fetched
		}

		var blockHeight int64
		fmt.Sscanf(block.Result.Block.Header.Height, "%d", &blockHeight)
		blockTime := block.Result.Block.Header.Time
		numTxs := len(block.Result.Block.Data.Txs)

		// Calculate time since previous block
		var timeSincePrev float64
		if !prevBlockTime.IsZero() {
			timeSincePrev = blockTime.Sub(prevBlockTime).Seconds()
		}
		prevBlockTime = blockTime

		// Only include blocks with transactions in the details
		if numTxs > 0 {
			totalTxs += int64(numTxs)

			detail := BlockDetail{
				Height:        blockHeight,
				Timestamp:     blockTime,
				TxCount:       numTxs,
				TimeSincePrev: timeSincePrev,
			}
			metrics.BlockDetails = append(metrics.BlockDetails, detail)

			if firstTxBlock == 0 {
				firstTxBlock = blockHeight
				firstBlockTime = blockTime
			}
			lastTxBlock = blockHeight
			lastBlockTime = blockTime
		}
	}

	metrics.FirstTxBlock = firstTxBlock
	metrics.LastTxBlock = lastTxBlock
	metrics.FirstBlockTime = firstBlockTime
	metrics.LastBlockTime = lastBlockTime
	metrics.TotalTxs = totalTxs

	if firstTxBlock > 0 {
		metrics.TotalBlocks = lastTxBlock - firstTxBlock + 1
	}

	// Calculate chain TPS and average block time
	if firstTxBlock > 0 && lastTxBlock > firstTxBlock {
		duration := lastBlockTime.Sub(firstBlockTime).Seconds()
		metrics.TotalDuration = duration
		if duration > 0 {
			metrics.ChainTPS = float64(totalTxs) / duration
			metrics.AvgBlockTime = duration / float64(metrics.TotalBlocks-1)
		}
	} else if totalTxs > 0 {
		// All transactions in a single block
		metrics.ChainTPS = float64(totalTxs)
		metrics.TotalDuration = 0
		metrics.AvgBlockTime = 0
	}

	return metrics, nil
}
