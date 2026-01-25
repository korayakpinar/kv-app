package main

import (
	"bytes"
	"context"
	"fmt"

	"github.com/korayakpinar/kvstore/pkg/mempool"
	"github.com/korayakpinar/kvstore/pkg/rpc"

	"runtime"
	"sync"

	abcitypes "github.com/cometbft/cometbft/abci/types"
	"github.com/dgraph-io/badger/v3"
)

// parsedTx holds pre-parsed transaction data
type parsedTx struct {
	key   []byte
	value []byte
	valid bool
}

// BlockSizeManager tracks transaction sizes and calculates safe drain limits
type BlockSizeManager struct {
	avgTxSize     float64 // Exponential moving average of tx sizes
	alpha         float64 // EMA smoothing factor (0.1 = slow adapt, 0.5 = fast adapt)
	safetyMargin  float64 // Safety margin for block capacity (e.g., 0.7 = 70%)
	minTxEstimate int     // Minimum tx size estimate (fallback)
	lastHeight    int64   // Last proposal height (for retry detection)
}

func NewBlockSizeManager() *BlockSizeManager {
	return &BlockSizeManager{
		avgTxSize:     350.0, // Initial estimate
		alpha:         0.3,   // Moderate adaptation speed
		safetyMargin:  0.85,  // 85% of capacity (conservative for consensus safety)
		minTxEstimate: 100,   // Minimum bytes per tx
	}
}

// UpdateAverage updates the EMA with actual block data
func (bsm *BlockSizeManager) UpdateAverage(totalBytes int64, txCount int) {
	if txCount == 0 {
		return
	}
	actualAvg := float64(totalBytes) / float64(txCount)
	bsm.avgTxSize = bsm.alpha*actualAvg + (1-bsm.alpha)*bsm.avgTxSize
}

// CalculateDrainLimit calculates how many txs to drain based on MaxTxBytes
func (bsm *BlockSizeManager) CalculateDrainLimit(maxTxBytes int64) int {
	avgSize := bsm.avgTxSize
	if avgSize < float64(bsm.minTxEstimate) {
		avgSize = float64(bsm.minTxEstimate)
	}

	// Calculate capacity with safety margin
	capacity := float64(maxTxBytes) * bsm.safetyMargin / avgSize
	return int(capacity)
}

// ShouldDrain returns true if we should drain for this height
// If same height is requested again, it's a retry (don't drain more!)
func (bsm *BlockSizeManager) ShouldDrain(height int64) bool {
	if height == bsm.lastHeight {
		// Same height = retry, don't drain more!
		return false
	}
	bsm.lastHeight = height
	return true
}

type KVStoreApplication struct {
	db               *badger.DB
	onGoingBlock     *badger.WriteBatch
	mempool          *mempool.ShardedMempool
	rpcServer        *rpc.Server
	blockSizeManager *BlockSizeManager
	pendingTxs       [][]byte // Txs from previous failed proposal rounds
}

var _ abcitypes.Application = (*KVStoreApplication)(nil)

func NewKVStoreApplication(db *badger.DB) *KVStoreApplication {
	mp := mempool.NewShardedMempool()

	// Start RPC Server
	srv := rpc.NewServer("tcp://0.0.0.0:8080", mp)
	go func() {
		if err := srv.Start(); err != nil {
			panic(err)
		}
	}()

	return &KVStoreApplication{
		db:               db,
		mempool:          mp,
		rpcServer:        srv,
		blockSizeManager: NewBlockSizeManager(),
	}
}

func (app *KVStoreApplication) Info(_ context.Context, info *abcitypes.RequestInfo) (*abcitypes.ResponseInfo, error) {
	return &abcitypes.ResponseInfo{}, nil
}

func (app *KVStoreApplication) Query(_ context.Context, req *abcitypes.RequestQuery) (*abcitypes.ResponseQuery, error) {
	resp := abcitypes.ResponseQuery{Key: req.Data}

	dbErr := app.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(req.Data)
		if err != nil {
			if err != badger.ErrKeyNotFound {
				return err
			}
			resp.Log = "key does not exist"
			return nil
		}

		return item.Value(func(val []byte) error {
			resp.Log = "exists"
			resp.Value = val
			return nil
		})
	})
	if dbErr != nil {
		return &abcitypes.ResponseQuery{Log: "error reading database"}, nil
	}
	return &resp, nil
}

func (app *KVStoreApplication) CheckTx(_ context.Context, check *abcitypes.RequestCheckTx) (*abcitypes.ResponseCheckTx, error) {
	code := app.isValid(check.Tx)
	return &abcitypes.ResponseCheckTx{Code: code}, nil
}

func (app *KVStoreApplication) InitChain(_ context.Context, chain *abcitypes.RequestInitChain) (*abcitypes.ResponseInitChain, error) {
	return &abcitypes.ResponseInitChain{}, nil
}

func (app *KVStoreApplication) PrepareProposal(_ context.Context, proposal *abcitypes.RequestPrepareProposal) (*abcitypes.ResponsePrepareProposal, error) {
	maxBytes := proposal.MaxTxBytes
	if maxBytes <= 0 {
		maxBytes = 10 * 1024 * 1024 // Default 10MB
	}

	var drainedTxs []*mempool.Transaction
	var newDrainCount int

	// Check if this is a retry (same height = consensus retry, don't drain more!)
	if app.blockSizeManager.ShouldDrain(proposal.Height) {
		// New height: calculate smart drain limit and drain
		drainLimit := app.blockSizeManager.CalculateDrainLimit(maxBytes)
		drainedTxs = app.mempool.Drain(drainLimit)
		newDrainCount = len(drainedTxs)

		// Clear pending txs from previous height
		app.pendingTxs = nil
	} else {
		// Retry: use pending txs from previous proposal, don't drain more!
		// This prevents losing txs when proposals timeout
		fmt.Printf("🔄 PrepareProposal: Retry (height %d), reusing %d pending txs\n",
			proposal.Height, len(app.pendingTxs))
	}

	// Select transactions that fit in the block
	var totalBytes int64
	var blockTxs [][]byte

	// Use 70% of MaxBytes (already factored in CalculateDrainLimit, but double-check)
	effectiveMaxBytes := int64(float64(maxBytes) * 0.95)

	for _, tx := range drainedTxs {
		txLen := int64(len(tx.Payload))
		if totalBytes+txLen > effectiveMaxBytes {
			// Re-inject leftovers back to mempool immediately
			if err := app.mempool.Push(tx); err == nil {
				// Successfully re-injected
			}
			continue
		}
		blockTxs = append(blockTxs, tx.Payload)
		totalBytes += txLen
	}

	// Also include pending txs from previous retry (if any)
	for _, txPayload := range app.pendingTxs {
		txLen := int64(len(txPayload))
		if totalBytes+txLen > effectiveMaxBytes {
			break
		}
		blockTxs = append(blockTxs, txPayload)
		totalBytes += txLen
	}

	// Store as pending for potential retry
	app.pendingTxs = blockTxs

	// DEBUG LOGGING
	if newDrainCount > 0 || len(blockTxs) > 0 {
		avgSize := app.blockSizeManager.avgTxSize
		fmt.Printf("📦 PrepareProposal: Height=%d | Drained=%d | Included=%d | AvgTxSize=%.0f | TotalBytes=%d\n",
			proposal.Height, newDrainCount, len(blockTxs), avgSize, totalBytes)
	}

	return &abcitypes.ResponsePrepareProposal{Txs: blockTxs}, nil
}

func (app *KVStoreApplication) ProcessProposal(_ context.Context, proposal *abcitypes.RequestProcessProposal) (*abcitypes.ResponseProcessProposal, error) {
	return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_ACCEPT}, nil
}

func (app *KVStoreApplication) FinalizeBlock(_ context.Context, req *abcitypes.RequestFinalizeBlock) (*abcitypes.ResponseFinalizeBlock, error) {
	numTxs := len(req.Txs)
	if numTxs == 0 {
		return &abcitypes.ResponseFinalizeBlock{}, nil
	}

	// Update EMA for average tx size
	var totalBytes int64
	for _, tx := range req.Txs {
		totalBytes += int64(len(tx))
	}
	app.blockSizeManager.UpdateAverage(totalBytes, numTxs)

	// Pre-allocate results and parsed transactions
	results := make([]*abcitypes.ExecTxResult, numTxs)
	parsed := make([]parsedTx, numTxs)

	// Parallel parsing phase - use all CPU cores
	numWorkers := runtime.NumCPU()
	if numWorkers > numTxs {
		numWorkers = numTxs
	}

	var wg sync.WaitGroup
	chunkSize := (numTxs + numWorkers - 1) / numWorkers

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			start := workerID * chunkSize
			end := start + chunkSize
			if end > numTxs {
				end = numTxs
			}

			for i := start; i < end; i++ {
				tx := req.Txs[i]
				// Parse key=value format
				idx := bytes.IndexByte(tx, '=')
				if idx > 0 && idx < len(tx)-1 {
					parsed[i] = parsedTx{
						key:   tx[:idx],
						value: tx[idx+1:],
						valid: true,
					}
				}
			}
		}(w)
	}
	wg.Wait()

	// Sequential write phase using WriteBatch for better performance
	app.onGoingBlock = app.db.NewWriteBatch()

	for i := 0; i < numTxs; i++ {
		if parsed[i].valid {
			// WriteBatch.Set is much faster than Transaction.Set
			if err := app.onGoingBlock.Set(parsed[i].key, parsed[i].value); err != nil {
				results[i] = &abcitypes.ExecTxResult{Code: 2}
				continue
			}
			results[i] = &abcitypes.ExecTxResult{Code: 0}
		} else {
			results[i] = &abcitypes.ExecTxResult{Code: 1}
		}
	}

	return &abcitypes.ResponseFinalizeBlock{
		TxResults: results,
	}, nil
}

func (app *KVStoreApplication) Commit(_ context.Context, commit *abcitypes.RequestCommit) (*abcitypes.ResponseCommit, error) {
	if app.onGoingBlock == nil {
		return &abcitypes.ResponseCommit{}, nil
	}
	err := app.onGoingBlock.Flush()
	app.onGoingBlock = nil

	// Advance mempool epoch to allow buffer recycling
	// This is safe here because CometBFT has finished processing the block
	app.mempool.AdvanceEpoch()

	return &abcitypes.ResponseCommit{}, err
}

func (app *KVStoreApplication) ListSnapshots(_ context.Context, snapshots *abcitypes.RequestListSnapshots) (*abcitypes.ResponseListSnapshots, error) {
	return &abcitypes.ResponseListSnapshots{}, nil
}

func (app *KVStoreApplication) OfferSnapshot(_ context.Context, snapshot *abcitypes.RequestOfferSnapshot) (*abcitypes.ResponseOfferSnapshot, error) {
	return &abcitypes.ResponseOfferSnapshot{}, nil
}

func (app *KVStoreApplication) LoadSnapshotChunk(_ context.Context, chunk *abcitypes.RequestLoadSnapshotChunk) (*abcitypes.ResponseLoadSnapshotChunk, error) {
	return &abcitypes.ResponseLoadSnapshotChunk{}, nil
}

func (app *KVStoreApplication) ApplySnapshotChunk(_ context.Context, chunk *abcitypes.RequestApplySnapshotChunk) (*abcitypes.ResponseApplySnapshotChunk, error) {
	return &abcitypes.ResponseApplySnapshotChunk{Result: abcitypes.ResponseApplySnapshotChunk_ACCEPT}, nil
}

func (app KVStoreApplication) ExtendVote(_ context.Context, extend *abcitypes.RequestExtendVote) (*abcitypes.ResponseExtendVote, error) {
	return &abcitypes.ResponseExtendVote{}, nil
}

func (app *KVStoreApplication) VerifyVoteExtension(_ context.Context, verify *abcitypes.RequestVerifyVoteExtension) (*abcitypes.ResponseVerifyVoteExtension, error) {
	return &abcitypes.ResponseVerifyVoteExtension{}, nil
}

func (app *KVStoreApplication) isValid(tx []byte) uint32 {
	// Fast validation using IndexByte instead of Split
	idx := bytes.IndexByte(tx, '=')
	if idx <= 0 || idx >= len(tx)-1 {
		return 1
	}
	return 0
}
