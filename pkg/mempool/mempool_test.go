package mempool

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestMempool_Basic(t *testing.T) {
	mp := NewShardedMempool()

	// Push
	tx := &Transaction{ID: 1, Payload: []byte("test")}
	err := mp.Push(tx)
	assert.NoError(t, err)

	// Drain
	txs := mp.Drain(100)
	assert.Len(t, txs, 1)
	assert.Equal(t, tx.ID, txs[0].ID)

	// Drain again (should be empty)
	txs = mp.Drain(100)
	assert.Len(t, txs, 0)
}

func TestMempool_Sharding(t *testing.T) {
	mp := NewShardedMempool()

	// Create txs that map to different shards
	// Shard = ID & 63 (default mask)
	tx1 := &Transaction{ID: 0, Payload: []byte("Shard 0")}
	tx2 := &Transaction{ID: 1, Payload: []byte("Shard 1")}
	tx3 := &Transaction{ID: 64, Payload: []byte("Shard 0 again")} // 64 & 63 = 0

	_ = mp.Push(tx1)
	_ = mp.Push(tx2)
	_ = mp.Push(tx3)

	// Manually inspect shards to verify routing (Whitebox testing)
	assert.Len(t, mp.shards[0].activeBuffer, 2)
	assert.Len(t, mp.shards[1].activeBuffer, 1)

	// Drain all
	txs := mp.Drain(100)
	assert.Len(t, txs, 3)
}

func TestMempool_Concurrency(t *testing.T) {
	mp := NewShardedMempool()
	count := 10000
	workers := 10

	var wg sync.WaitGroup
	wg.Add(workers)

	// Concurrent Push
	for i := 0; i < workers; i++ {
		go func(offset int) {
			defer wg.Done()
			for j := 0; j < count; j++ {
				id := uint64(offset*count + j)
				_ = mp.Push(&Transaction{ID: id, Payload: nil})
			}
		}(i)
	}

	// Concurrent Drain (Simulate Block Production)
	var drainCount atomic.Int64
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				// Final drain
				txs := mp.Drain(100000)
				drainCount.Add(int64(len(txs)))
				return
			default:
				txs := mp.Drain(100000)
				drainCount.Add(int64(len(txs)))
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
	close(done)
	time.Sleep(10 * time.Millisecond) // Wait for final drain loop to finish

	assert.Equal(t, int64(workers*count), drainCount.Load())
}

func TestMempool_NilTransaction(t *testing.T) {
	mp := NewShardedMempool()

	err := mp.Push(nil)
	assert.Error(t, err)
	assert.Equal(t, ErrNilTransaction, err)
}

func TestDrain_MaxLimit(t *testing.T) {
	mp := NewShardedMempool()

	// Push 100 transactions
	for i := 0; i < 100; i++ {
		_ = mp.Push(&Transaction{ID: uint64(i), Payload: nil})
	}

	// Drain only 10
	txs := mp.Drain(10)
	assert.Len(t, txs, 10)

	// Drain remaining
	txs = mp.Drain(1000)
	assert.Len(t, txs, 90)
}

func TestDrain_RoundRobin(t *testing.T) {
	mp := NewShardedMempool()

	// Push to shard 0 and shard 1
	for i := 0; i < 10; i++ {
		_ = mp.Push(&Transaction{ID: 0, Payload: nil}) // Shard 0
		_ = mp.Push(&Transaction{ID: 1, Payload: nil}) // Shard 1
	}

	// First drain starts from shard 1 (round-robin counter starts at 0, then increments)
	drain1 := mp.Drain(5)
	assert.Len(t, drain1, 5)

	// Continue draining - should continue round-robin
	drain2 := mp.Drain(5)
	assert.Len(t, drain2, 5)

	// Total should be 10 remaining
	drain3 := mp.Drain(100)
	assert.Len(t, drain3, 10)
}

func TestDrain_ZeroOrNegative(t *testing.T) {
	mp := NewShardedMempool()
	_ = mp.Push(&Transaction{ID: 1, Payload: nil})

	txs := mp.Drain(0)
	assert.Nil(t, txs)

	txs = mp.Drain(-1)
	assert.Nil(t, txs)

	// Transactions still there
	txs = mp.Drain(1)
	assert.Len(t, txs, 1)
}

func TestGenerationalPool_Lifecycle(t *testing.T) {
	pool := NewGenerationalPool(3, 1024)

	// Allocate buffer
	buf1 := pool.Get(100)
	assert.Len(t, buf1, 100)
	assert.GreaterOrEqual(t, cap(buf1), 1024)

	// Return to pool
	pool.Put(buf1)

	// Immediately getting should allocate new (not yet recycled)
	buf2 := pool.Get(100)
	assert.NotSame(t, &buf1[0], &buf2[0]) // Should be different buffer

	// Advance epoch twice
	pool.AdvanceEpoch()
	pool.AdvanceEpoch()

	// Now buf1 should be available
	pool.Put(buf2)
	pool.AdvanceEpoch()
	pool.AdvanceEpoch()

	buf3 := pool.Get(50)
	// Note: We can't guarantee which buffer we get, but it should work
	assert.Len(t, buf3, 50)
}

func TestConfig_PowerOfTwo(t *testing.T) {
	// Non-power of 2 should be rounded up
	cfg := Config{ShardCount: 50}
	mp := NewShardedMempoolWithConfig(cfg)
	assert.Equal(t, 64, len(mp.shards))

	// Power of 2 should stay the same
	cfg = Config{ShardCount: 32}
	mp = NewShardedMempoolWithConfig(cfg)
	assert.Equal(t, 32, len(mp.shards))
}

func TestAdvanceEpoch(t *testing.T) {
	mp := NewShardedMempool()

	initialEpoch := mp.payloadPool.currentEpoch.Load()
	mp.AdvanceEpoch()

	assert.Equal(t, initialEpoch+1, mp.payloadPool.currentEpoch.Load())
}

func BenchmarkMempoolPush(b *testing.B) {
	mp := NewShardedMempool()

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := uint64(0)
		payload := make([]byte, 308)
		for pb.Next() {
			_ = mp.Push(&Transaction{ID: i, Payload: payload})
			i++
		}
	})
}

func BenchmarkMempoolDrain(b *testing.B) {
	mp := NewShardedMempool()

	// Pre-fill
	for i := 0; i < 10000; i++ {
		_ = mp.Push(&Transaction{ID: uint64(i), Payload: nil})
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		mp.Drain(1000)
		// Refill for next iteration
		for j := 0; j < 1000; j++ {
			_ = mp.Push(&Transaction{ID: uint64(j), Payload: nil})
		}
	}
}

func BenchmarkGenerationalPool(b *testing.B) {
	pool := NewGenerationalPool(3, 1024)

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			buf := pool.Get(308)
			pool.Put(buf)
		}
	})
}

// BenchmarkMempoolLifecycle measures the full transaction lifecycle:
// Push transactions, then Drain them (simulating block production).
// This is a realistic blockchain scenario.
func BenchmarkMempoolLifecycle(b *testing.B) {
	mp := NewShardedMempool()
	payload := make([]byte, 308)
	batchSize := 1000 // Transactions per "block"

	b.ResetTimer()
	b.ReportAllocs()
	b.SetBytes(int64(308 * batchSize))

	for i := 0; i < b.N; i++ {
		// Push phase (simulates receiving transactions)
		for j := 0; j < batchSize; j++ {
			_ = mp.Push(&Transaction{ID: uint64(i*batchSize + j), Payload: payload})
		}

		// Drain phase (simulates block production)
		txs := mp.Drain(batchSize)
		_ = txs

		// Epoch advance (simulates block finalization)
		mp.AdvanceEpoch()
	}
}

// BenchmarkMempoolLifecycleParallel measures concurrent push with periodic drain.
// More realistic: multiple producers, single consumer (block producer).
func BenchmarkMempoolLifecycleParallel(b *testing.B) {
	mp := NewShardedMempool()
	payload := make([]byte, 308)

	// Background drainer (simulates block production every 100ms)
	done := make(chan struct{})
	var totalDrained atomic.Int64
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				txs := mp.Drain(10000)
				totalDrained.Add(int64(len(txs)))
				time.Sleep(10 * time.Millisecond)
			}
		}
	}()

	b.ResetTimer()
	b.ReportAllocs()
	b.SetBytes(308)

	b.RunParallel(func(pb *testing.PB) {
		i := uint64(0)
		for pb.Next() {
			_ = mp.Push(&Transaction{ID: i, Payload: payload})
			i++
		}
	})

	b.StopTimer()
	close(done)

	// Final drain
	for {
		txs := mp.Drain(100000)
		if len(txs) == 0 {
			break
		}
		totalDrained.Add(int64(len(txs)))
	}
}
