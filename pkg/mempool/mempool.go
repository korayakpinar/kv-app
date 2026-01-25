package mempool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/korayakpinar/kvstore/pkg/rpc"
)

// Config holds all configurable parameters for the ShardedMempool.
type Config struct {
	ShardCount         int // Number of shards (power of 2). Default: 64
	InitialBufferCap   int // Initial capacity for active buffers. Default: 4096
	MaxActiveBufferCap int // Max capacity per shard before dropping. Default: 16384
	MaxPayloadSize     int // Max size for pooled payloads. Default: 1024
	PoolWindowSize     int // Generational pool epochs (safety window). Default: 3
}

// DefaultConfig returns sensible defaults for high-performance usage.
func DefaultConfig() Config {
	return Config{
		ShardCount:         64,
		InitialBufferCap:   4096,
		MaxActiveBufferCap: 16384,
		MaxPayloadSize:     1024,
		PoolWindowSize:     3,
	}
}

var (
	ErrMempoolFull    = errors.New("mempool shard full")
	ErrNilTransaction = errors.New("nil transaction")
)

// ============================================================================
// Generational Pool - Epoch-based buffer recycling
// ============================================================================

// epochBucket holds buffers waiting to be recycled.
type epochBucket struct {
	mu      sync.Mutex
	buffers [][]byte
}

// GenerationalPool implements epoch-based buffer recycling.
// Buffers are quarantined for windowSize epochs before being recycled.
// This prevents use-after-free when consumers (e.g., CometBFT) hold references.
type GenerationalPool struct {
	epochs         []*epochBucket
	windowSize     int
	maxPayloadSize int
	currentEpoch   atomic.Uint32
}

// NewGenerationalPool creates a new epoch-based buffer pool.
func NewGenerationalPool(windowSize, maxPayloadSize int) *GenerationalPool {
	if windowSize < 2 {
		windowSize = 2 // At least 2 epochs for safety
	}

	gp := &GenerationalPool{
		epochs:         make([]*epochBucket, windowSize),
		windowSize:     windowSize,
		maxPayloadSize: maxPayloadSize,
	}

	for i := 0; i < windowSize; i++ {
		gp.epochs[i] = &epochBucket{
			buffers: make([][]byte, 0, 256),
		}
	}

	return gp
}

// Get returns a buffer of the requested size.
// If a recycled buffer is available and large enough, it's reused.
// Otherwise, a new buffer is allocated.
func (gp *GenerationalPool) Get(size int) []byte {
	if size > gp.maxPayloadSize {
		// Large payloads bypass the pool
		return make([]byte, size)
	}

	// Try to get from the "safe" epoch (windowSize-1 epochs ago)
	current := gp.currentEpoch.Load()
	safeEpoch := int((current + 1) % uint32(gp.windowSize))
	bucket := gp.epochs[safeEpoch]

	bucket.mu.Lock()
	if len(bucket.buffers) > 0 {
		// Pop from the end
		buf := bucket.buffers[len(bucket.buffers)-1]
		bucket.buffers = bucket.buffers[:len(bucket.buffers)-1]
		bucket.mu.Unlock()

		// Return slice of requested size (capacity preserved)
		return buf[:size]
	}
	bucket.mu.Unlock()

	// No recycled buffer available, allocate new
	return make([]byte, size, gp.maxPayloadSize)
}

// Put returns a buffer to the pool for future recycling.
// The buffer will only be available after windowSize epochs.
func (gp *GenerationalPool) Put(buf []byte) {
	if cap(buf) < gp.maxPayloadSize {
		// Don't pool undersized buffers
		return
	}

	current := gp.currentEpoch.Load()
	bucket := gp.epochs[current%uint32(gp.windowSize)]

	bucket.mu.Lock()
	bucket.buffers = append(bucket.buffers, buf[:0]) // Reset length
	bucket.mu.Unlock()
}

// AdvanceEpoch moves to the next epoch.
// Call this at block boundaries (e.g., after FinalizeBlock).
func (gp *GenerationalPool) AdvanceEpoch() {
	gp.currentEpoch.Add(1)
}

// ============================================================================
// Transaction & Shard
// ============================================================================

// Transaction represents a unit of work.
type Transaction struct {
	ID      uint64
	Payload []byte
}

// MempoolShard represents a single shard in the mempool.
// Struct is sized to minimize false sharing between shards.
type MempoolShard struct {
	mu           sync.Mutex
	activeBuffer []*Transaction
	_pad         [64 - 32]byte // Pad to ~64 bytes (cache line)
}

// ============================================================================
// ShardedMempool
// ============================================================================

// ShardedMempool implements a high-performance, sharded mempool
// with epoch-based buffer pooling for safe memory recycling.
type ShardedMempool struct {
	shards         []*MempoolShard
	slicePool      *sync.Pool
	payloadPool    *GenerationalPool
	lastDrainStart atomic.Uint32 // Round-robin fairness
	txIDCounter    atomic.Uint64 // Server-side ID generation for fair sharding
	config         Config
	shardMask      uint64
}

// NewShardedMempool creates a new Mempool with default configuration.
func NewShardedMempool() *ShardedMempool {
	return NewShardedMempoolWithConfig(DefaultConfig())
}

// NewShardedMempoolWithConfig creates a new Mempool with custom configuration.
func NewShardedMempoolWithConfig(cfg Config) *ShardedMempool {
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = 64
	}
	// Ensure power of 2
	if cfg.ShardCount&(cfg.ShardCount-1) != 0 {
		// Round up to next power of 2
		v := cfg.ShardCount
		v--
		v |= v >> 1
		v |= v >> 2
		v |= v >> 4
		v |= v >> 8
		v |= v >> 16
		v++
		cfg.ShardCount = v
	}

	mp := &ShardedMempool{
		shards:      make([]*MempoolShard, cfg.ShardCount),
		config:      cfg,
		shardMask:   uint64(cfg.ShardCount - 1),
		payloadPool: NewGenerationalPool(cfg.PoolWindowSize, cfg.MaxPayloadSize),
		slicePool: &sync.Pool{
			New: func() interface{} {
				return make([]*Transaction, 0, cfg.InitialBufferCap)
			},
		},
	}

	for i := 0; i < cfg.ShardCount; i++ {
		mp.shards[i] = &MempoolShard{
			activeBuffer: make([]*Transaction, 0, cfg.InitialBufferCap),
		}
	}

	return mp
}

// Push adds a transaction to the mempool.
// It is thread-safe and non-blocking (waits only for shard lock).
func (mp *ShardedMempool) Push(tx *Transaction) error {
	if tx == nil {
		return ErrNilTransaction
	}

	// 1. Route
	shardID := tx.ID & mp.shardMask
	shard := mp.shards[shardID]

	// 2. Lock
	shard.mu.Lock()

	// 3. Backpressure check
	if len(shard.activeBuffer) >= mp.config.MaxActiveBufferCap {
		shard.mu.Unlock()
		return ErrMempoolFull
	}

	// 4. Append
	shard.activeBuffer = append(shard.activeBuffer, tx)

	// 5. Unlock
	shard.mu.Unlock()

	return nil
}

// Drain retrieves up to max transactions from the mempool.
// Uses round-robin shard iteration for fairness.
func (mp *ShardedMempool) Drain(max int) []*Transaction {
	if max <= 0 {
		return nil
	}

	// Use max for initial capacity, capped for sanity
	initCap := max
	if initCap > mp.config.InitialBufferCap {
		initCap = mp.config.InitialBufferCap
	}
	result := make([]*Transaction, 0, initCap)

	// Round-robin: start from a different shard each time
	shardCount := len(mp.shards)
	start := int(mp.lastDrainStart.Add(1) % uint32(shardCount))

	for j := 0; j < shardCount && len(result) < max; j++ {
		i := (start + j) % shardCount
		shard := mp.shards[i]

		shard.mu.Lock()

		if len(shard.activeBuffer) == 0 {
			shard.mu.Unlock()
			continue
		}

		drained := shard.activeBuffer
		remaining := max - len(result)

		if len(drained) > remaining {
			// Take only what we need, leave the rest
			result = append(result, drained[:remaining]...)

			// Keep leftover in shard (move to front)
			leftover := drained[remaining:]
			newBuf := mp.slicePool.Get().([]*Transaction)
			newBuf = append(newBuf, leftover...)
			shard.activeBuffer = newBuf

			// Clear references in the old slice and return to pool
			for k := range drained {
				drained[k] = nil
			}
			drained = drained[:0]
			mp.slicePool.Put(drained)

			shard.mu.Unlock()
			break // We've hit max
		}

		// Take all from this shard
		result = append(result, drained...)

		// Get fresh buffer from pool
		newBuf := mp.slicePool.Get().([]*Transaction)
		shard.activeBuffer = newBuf

		shard.mu.Unlock()

		// Clear references and return drained buffer to pool
		for k := range drained {
			drained[k] = nil
		}
		drained = drained[:0]
		mp.slicePool.Put(drained)
	}

	return result
}

// DrainAll retrieves ALL transactions from the mempool.
// Use with caution - may cause memory spike if mempool is very full.
// For block production, the caller should handle MaxTxBytes filtering.
func (mp *ShardedMempool) DrainAll() []*Transaction {
	// Calculate total capacity to avoid multiple allocations
	totalCap := len(mp.shards) * mp.config.InitialBufferCap
	result := make([]*Transaction, 0, totalCap)

	for i := 0; i < len(mp.shards); i++ {
		shard := mp.shards[i]

		shard.mu.Lock()

		if len(shard.activeBuffer) == 0 {
			shard.mu.Unlock()
			continue
		}

		drained := shard.activeBuffer

		// Get fresh buffer from pool
		newBuf := mp.slicePool.Get().([]*Transaction)
		shard.activeBuffer = newBuf

		shard.mu.Unlock()

		// Accumulate all
		result = append(result, drained...)

		// Clear references and return drained buffer to pool
		for k := range drained {
			drained[k] = nil
		}
		drained = drained[:0]
		mp.slicePool.Put(drained)
	}

	return result
}

// AdvanceEpoch advances the generational pool epoch.
// Call this after block finalization to allow buffer recycling.
func (mp *ShardedMempool) AdvanceEpoch() {
	mp.payloadPool.AdvanceEpoch()
}

// Handle implements the rpc.RPCHandler interface.
// Acts as the bridge between RPC Server and the Mempool.
// CRITICAL: We MUST copy the payload because the buffer from gnet is ephemeral.
func (mp *ShardedMempool) Handle(ctx context.Context, header rpc.Header, payload []byte) ([]byte, error) {
	// 1. Get buffer from generational pool
	data := mp.payloadPool.Get(len(payload))
	copy(data, payload)

	// 2. Generate server-side ID for fair sharding (client-agnostic)
	// Using atomic counter ensures even distribution across all shards
	txID := mp.txIDCounter.Add(1)

	tx := &Transaction{
		ID:      txID,
		Payload: data,
	}

	// 3. Push to Sharded Mempool
	if err := mp.Push(tx); err != nil {
		// On error, we could return buffer to pool, but it's fine to let it GC
		return nil, err
	}

	// 4. Acknowledge (0x01 = OK)
	return []byte{0x01}, nil
}

// RecyclePayload returns a transaction's payload buffer to the generational pool.
// Call this after the transaction has been fully processed (e.g., after FinalizeBlock).
func (mp *ShardedMempool) RecyclePayload(payload []byte) {
	mp.payloadPool.Put(payload)
}

// Config returns the current configuration (read-only).
func (mp *ShardedMempool) Config() Config {
	return mp.config
}
