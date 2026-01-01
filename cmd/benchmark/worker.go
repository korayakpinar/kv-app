package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	customrpc "github.com/korayakpinar/kvstore/pkg/rpc"
)

// BroadcastResponse represents the RPC response for broadcast endpoints
type BroadcastResponse struct {
	Result struct {
		Code int    `json:"code"`
		Log  string `json:"log"`
		Hash string `json:"hash"`
	} `json:"result"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    string `json:"data"`
	} `json:"error"`
}

// Worker represents a single benchmark worker that sends transactions
type Worker struct {
	id        int
	client    *http.Client
	rpcClient *customrpc.Client // Custom RPC client (optional)
	endpoint  string
	metrics   *Metrics
}

// WorkerPool manages a pool of workers for parallel transaction sending
type WorkerPool struct {
	config      *Config
	metrics     *Metrics
	workers     []*Worker
	txChan      chan Transaction
	wg          sync.WaitGroup
	rateLimiter <-chan time.Time
}

// NewWorkerPool creates a new worker pool
func NewWorkerPool(config *Config, metrics *Metrics) *WorkerPool {
	pool := &WorkerPool{
		config:  config,
		metrics: metrics,
		workers: make([]*Worker, config.Workers),
		txChan:  make(chan Transaction, config.Workers*10), // Buffered channel
	}

	// Setup rate limiter if configured
	if config.RateLimit > 0 {
		interval := time.Second / time.Duration(config.RateLimit)
		pool.rateLimiter = time.Tick(interval)
	}

	// Create shared RPC client if enabled
	var rpcClient *customrpc.Client
	if config.UseRPC {
		var err error
		// Use pool size = workers count to support full concurrency
		rpcClient, err = customrpc.NewClient(config.RPCAddr, config.Workers)
		if err != nil {
			panic(fmt.Sprintf("Failed to connect to RPC server: %v", err))
		}
		fmt.Printf("🔌 Connected to Custom RPC at %s\n", config.RPCAddr)
	}

	// Create workers with individual HTTP clients for connection pooling
	for i := 0; i < config.Workers; i++ {
		w := &Worker{
			id:        i,
			endpoint:  config.BroadcastURL(),
			metrics:   metrics,
			rpcClient: rpcClient, // Shared RPC client (thread-safe)
			client: &http.Client{
				Timeout: 60 * time.Second,
				Transport: &http.Transport{
					MaxIdleConns:        200,
					MaxIdleConnsPerHost: 200,
					IdleConnTimeout:     90 * time.Second,
					DisableKeepAlives:   false,
				},
			},
		}
		pool.workers[i] = w
	}

	return pool
}

// Start begins all workers
func (p *WorkerPool) Start() {
	for _, worker := range p.workers {
		p.wg.Add(1)
		go func(w *Worker) {
			defer p.wg.Done()
			w.Run(p.txChan)
		}(worker)
	}
}

// Submit adds a transaction to the work queue (with optional rate limiting)
func (p *WorkerPool) Submit(tx Transaction) {
	if p.rateLimiter != nil {
		<-p.rateLimiter // Wait for rate limiter
	}
	p.txChan <- tx
}

// Close signals workers to stop and waits for completion
func (p *WorkerPool) Close() {
	close(p.txChan)
	p.wg.Wait()
}

// Run processes transactions from the channel
func (w *Worker) Run(txChan <-chan Transaction) {
	for tx := range txChan {
		w.sendTransaction(tx)
	}
}

// sendTransaction sends a single transaction via the configured broadcast endpoint
func (w *Worker) sendTransaction(tx Transaction) {
	start := time.Now()

	// 1. RPC Path
	if w.rpcClient != nil {
		// CommandID 0x01 = Push Transaction
		// Payload is raw bytes of "Key=Value"
		payload := []byte(tx.TxPayload())

		resp, err := w.rpcClient.Send(0x01, payload)
		latency := time.Since(start)

		if err != nil {
			w.metrics.RecordFailure()
			return
		}

		// Check for application level error if response is empty/nil?
		// Our current protocol returns []byte{0x01} for success.
		if len(resp) == 0 {
			// Could be failure
			w.metrics.RecordFailure()
			return
		}

		w.metrics.RecordSuccess()
		w.metrics.RecordLatency(latency)
		return
	}

	// 2. HTTP Path (Legacy)
	// URL encode the transaction payload
	payload := url.QueryEscape(fmt.Sprintf(`"%s"`, tx.TxPayload()))
	reqURL := fmt.Sprintf("%s?tx=%s", w.endpoint, payload)

	resp, err := w.client.Get(reqURL)
	latency := time.Since(start)

	if err != nil {
		w.metrics.RecordFailure()
		return
	}
	defer resp.Body.Close()

	// Read and parse the response body
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		w.metrics.RecordFailure()
		return
	}

	if resp.StatusCode != http.StatusOK {
		w.metrics.RecordFailure()
		return
	}

	// Parse JSON response to check for errors
	var broadcastResp BroadcastResponse
	if err := json.Unmarshal(body, &broadcastResp); err != nil {
		w.metrics.RecordFailure()
		return
	}

	// Check for RPC-level error
	if broadcastResp.Error != nil {
		w.metrics.RecordFailure()
		return
	}

	// Check for application-level error (non-zero code)
	if broadcastResp.Result.Code != 0 {
		w.metrics.RecordFailure()
		return
	}

	w.metrics.RecordSuccess()
	w.metrics.RecordLatency(latency)
}

// RunBenchmark executes the full benchmark with the given configuration
func RunBenchmark(config *Config, metrics *Metrics) error {
	pool := NewWorkerPool(config, metrics)
	generator := NewGenerator(config.Prefix)

	fmt.Printf("🚀 Starting benchmark with %d transactions using %d workers...\n",
		config.TotalTxs, config.Workers)
	fmt.Printf("📡 Broadcast mode: %s\n", config.BroadcastMode)
	if config.RateLimit > 0 {
		fmt.Printf("⏱️  Rate limit: %d tx/s\n", config.RateLimit)
	}

	// Start workers
	pool.Start()

	// Start timing
	metrics.Start()

	// Generate and submit transactions
	progressInterval := config.TotalTxs / 10
	if progressInterval == 0 {
		progressInterval = 1
	}

	for i := 0; i < config.TotalTxs; i++ {
		tx := generator.GenerateOne(0, i)
		pool.Submit(tx)

		// Progress indicator every 10%
		if (i+1)%progressInterval == 0 {
			progress := float64(i+1) / float64(config.TotalTxs) * 100
			fmt.Printf("📤 Progress: %.0f%% (%d/%d transactions submitted)\n",
				progress, i+1, config.TotalTxs)
		}
	}

	// Wait for all workers to finish
	pool.Close()

	// Stop timing
	metrics.Stop()

	fmt.Println("✅ All transactions sent!")
	return nil
}
