package mempool

import (
	"sync"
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
	// Shard = ID & 63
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
	drainCount := 0
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				// Final drain
				txs := mp.Drain(100000)
				drainCount += len(txs)
				return
			default:
				txs := mp.Drain(100000)
				drainCount += len(txs)
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
	close(done)
	time.Sleep(10 * time.Millisecond) // Wait for final drain loop to finish

	assert.Equal(t, workers*count, drainCount)
}

func BenchmarkMempoolPush(b *testing.B) {
	mp := NewShardedMempool()
	tx := &Transaction{ID: 1, Payload: make([]byte, 308)}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := uint64(0)
		for pb.Next() {
			tx.ID = i
			_ = mp.Push(tx)
			i++
		}
	})
}
