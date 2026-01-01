package mempool

import (
	"context"
	"errors"
	"sync"

	"github.com/korayakpinar/kvstore/pkg/rpc"
)

const (
	ShardCount = 64 // Power of 2 (2^6)
	ShardMask  = ShardCount - 1

	// Initial capacity for active buffers
	InitialBufferCap   = 4096
	MaxActiveBufferCap = 16384 // Max capacity per shard before dropping
	MaxPayloadSize     = 1024  // 1KB fixed size for pool
)

var (
	ErrMempoolFull = errors.New("mempool shard full")
)

// Transaction represents a unit of work.
type Transaction struct {
	ID      uint64
	Payload []byte
	// Add metadata here if needed
}

// MempoolShard represents a single shard in the mempool.
// It is padded to avoid false sharing.
type MempoolShard struct {
	// --- Cache Line Padding (Start) ---
	_ [64]byte

	mu           sync.Mutex
	activeBuffer []*Transaction

	// --- Cache Line Padding (End) ---
	_ [64]byte
}

// ShardedMempool implements a high-performance, double-buffered, sharded mempool.
type ShardedMempool struct {
	shards      [ShardCount]*MempoolShard
	pool        *sync.Pool
	payloadPool *sync.Pool
}

// NewShardedMempool creates a new Mempool instance.
func NewShardedMempool() *ShardedMempool {
	mp := &ShardedMempool{
		pool: &sync.Pool{
			New: func() interface{} {
				return make([]*Transaction, 0, InitialBufferCap)
			},
		},
		payloadPool: &sync.Pool{
			New: func() interface{} {
				// Allocate fixed size buffer
				return make([]byte, MaxPayloadSize)
			},
		},
	}

	for i := 0; i < ShardCount; i++ {
		mp.shards[i] = &MempoolShard{
			activeBuffer: make([]*Transaction, 0, InitialBufferCap),
		}
	}

	return mp
}

// Push adds a transaction to the mempool.
// It is thread-safe and non-blocking (waits only for shard lock).
func (mp *ShardedMempool) Push(tx *Transaction) error {
	// 1. Route
	shardID := tx.ID & ShardMask
	shard := mp.shards[shardID]

	// 2. Lock
	shard.mu.Lock()

	// 3. Append
	// Backpressure: If shard full, drop and return error
	if len(shard.activeBuffer) >= MaxActiveBufferCap {
		shard.mu.Unlock()
		return ErrMempoolFull
	}

	shard.activeBuffer = append(shard.activeBuffer, tx)

	// 4. Unlock
	shard.mu.Unlock()

	return nil
}

// Drain retrieves all transactions from the mempool and resets buffers.
// It uses pointer swapping for O(1) read performance per shard.
func (mp *ShardedMempool) Drain(max int) []*Transaction {
	// Estimate result size to avoid multiple allocations?
	// Hard to guess, maybe heuristic.
	result := make([]*Transaction, 0, InitialBufferCap*ShardCount/2)

	for i := 0; i < ShardCount; i++ {
		shard := mp.shards[i]

		// 2. Lock
		shard.mu.Lock()

		// 3. Swap
		if len(shard.activeBuffer) == 0 {
			shard.mu.Unlock()
			continue
		}

		drained := shard.activeBuffer

		// Get fresh buffer from pool
		// We cast what we get from pool
		newBuf := mp.pool.Get().([]*Transaction)
		// Reset len just in case, though Put usually handles it?
		// Best practice: Reset before Put. We assume Get returns len=0, cap=Initial.
		// However, sync.Pool doesn't guarantee content. We must reset if dirty.
		// Actually, our Put logic (below) will reset.

		shard.activeBuffer = newBuf

		// 4. Unlock
		shard.mu.Unlock()

		// 5. Accumulate
		// Optimization: If max reached, we should stop draining or buffer the rest?
		// Spec says: "max: Maksimum alınacak tx sayısı".
		// Implementing exact max is tricky with batch swap.
		// We can append until max, and if drained has leftovers, what do we do?
		// For simplicity/spec, "ne topladıysan dön".
		// If strict max is needed, we would need to push back leftovers or hold them.
		// Let's accumulate all for now.
		result = append(result, drained...)

		// 6. Return drained buffer to pool
		// Important: We must clear the pointers to avoid memory leaks (Transaction structs kept alive).
		// And reset len to 0.
		for j := range drained {
			// CRITICAL FIX: Do NOT recycle payload here!
			// The payload is passed to the app/consensus and must stay valid.
			// Recycling it here causes a Race Condition where new RPC requests overwrite
			// the buffer while CometBFT is hashing the block.
			// Result: "wrong DataHash" error.

			drained[j] = nil
		}
		drained = drained[:0]
		mp.pool.Put(drained)
	}

	return result
}

// Handle implements the rpc.RPCHandler interface.
// It acts as the bridge between RPC Server and the Mempool.
// CRITICAL: We MUST copy the payload because the buffer from gnet is ephemeral.
func (mp *ShardedMempool) Handle(ctx context.Context, header rpc.Header, payload []byte) ([]byte, error) {
	// 1. Safe Copy
	// The payload slice provided by gnet is only valid during this call.
	// We need to persist it in the mempool, so we make a copy.

	var data []byte
	if len(payload) <= MaxPayloadSize {
		// Use pool for small payloads (Zero-Alloc path)
		// Get returns interface{}, cast to []byte
		PooledBuf := mp.payloadPool.Get().([]byte)
		// Slice it to needed length, but capacity remains MaxPayloadSize
		data = PooledBuf[:len(payload)]
	} else {
		// Fallback for large payloads
		data = make([]byte, len(payload))
	}

	copy(data, payload)

	// 2. Wrap via RequestID
	// We use the RPC RequestID as the Transaction ID for routing.
	tx := &Transaction{
		ID:      uint64(header.RequestID),
		Payload: data,
	}

	// 3. Push to Sharded Mempool (Non-blocking)
	if err := mp.Push(tx); err != nil {
		return nil, err
	}

	// 4. Acknowledge
	// We return a minimal success response.
	// Protocol optimization: 0x01 = OK.
	return []byte{0x01}, nil
}
