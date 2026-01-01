package mempool

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/korayakpinar/kvstore/pkg/rpc"

	"github.com/stretchr/testify/assert"
)

func TestMempool_RPCIntegration(t *testing.T) {
	// 1. Setup Mempool (implements RPCHandler)
	mp := NewShardedMempool()

	// 2. Start RPC Server
	// Use dynamic port to avoid conflicts
	port, err := getFreePort()
	if err != nil {
		t.Fatal(err)
	}
	serverAddr := fmt.Sprintf("tcp://127.0.0.1:%d", port)
	clientAddr := fmt.Sprintf("127.0.0.1:%d", port)

	server := rpc.NewServer(serverAddr, mp)
	go func() {
		if err := server.Start(); err != nil {
			t.Logf("Server returned: %v", err)
		}
	}()
	time.Sleep(100 * time.Millisecond) // Wait for boot

	// 3. Connect Client
	client, err := rpc.NewClient(clientAddr, 1)
	assert.NoError(t, err)
	defer client.Close()

	// 4. Send Request
	// reqID := uint32(12345) // Handled by client/server implicitly for now
	payload := []byte("Integration Data")

	resp, err := client.Send(0x01, payload)
	assert.NoError(t, err)
	assert.Equal(t, []byte{0x01}, resp) // Ack

	// 5. Verify Mempool
	// Drain and look for our data
	txs := mp.Drain(100)
	assert.Len(t, txs, 1)
	assert.Equal(t, payload, txs[0].Payload)
}

func getFreePort() (int, error) {
	addr, err := net.ResolveTCPAddr("tcp", "localhost:0")
	if err != nil {
		return 0, err
	}
	l, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func BenchmarkRPCIntegration(b *testing.B) {
	// 1. Setup Stack
	mp := NewShardedMempool()

	port, err := getFreePort()
	if err != nil {
		b.Fatal(err)
	}

	serverAddr := fmt.Sprintf("tcp://127.0.0.1:%d", port)
	clientAddr := fmt.Sprintf("127.0.0.1:%d", port)

	server := rpc.NewServer(serverAddr, mp)
	go server.Start()
	time.Sleep(100 * time.Millisecond)

	// 2. Client Pool
	// We need enough connections to saturate the server/benchmark
	poolSize := 50
	client, err := rpc.NewClient(clientAddr, poolSize)
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()

	payload := make([]byte, 100) // 100 bytes payload

	b.ResetTimer()
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))

	// 3. Run Parallel
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// This exercises:
			// Client Serialize -> TCP Write -> Server Read -> Packet Decode -> Mempool Copy -> Mempool Lock/Push -> Server Write Ack -> Client Read Ack
			_, err := client.Send(0x01, payload)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestMempool_Backpressure(t *testing.T) {
	mp := NewShardedMempool()

	// 1. Fill Shard 0
	// targetShardID := uint64(0)

	// Push MaxActiveBufferCap txs
	for i := 0; i < MaxActiveBufferCap; i++ {
		// ID = i * 64 maps to Shard 0
		id := uint64(i) * 64
		err := mp.Push(&Transaction{ID: id, Payload: []byte("fill")})
		assert.NoError(t, err)
	}

	// 2. Push one more -> Should Fail
	err := mp.Push(&Transaction{ID: 0, Payload: []byte("overflow")})
	assert.Error(t, err)
	assert.Equal(t, ErrMempoolFull, err)
}

func TestMempool_RPC_Backpressure(t *testing.T) {
	mp := NewShardedMempool()

	port, _ := getFreePort()
	// Server needs "tcp://...", Client needs "host:port" for net.Dial?
	// Actually NewServer takes "tcp://..." for gnet.
	// NewClient takes "host:port" usually, or handled by net.Dial.
	// The error "too many colons" suggests we passed "tcp://..." to net.Dial which expects "host:port" or "[ipv6]:port".
	// Let's strip scheme for client.

	serverAddr := fmt.Sprintf("tcp://127.0.0.1:%d", port)
	clientAddr := fmt.Sprintf("127.0.0.1:%d", port)

	server := rpc.NewServer(serverAddr, mp)
	go server.Start()
	time.Sleep(100 * time.Millisecond)

	client, err := rpc.NewClient(clientAddr, 1)
	if !assert.NoError(t, err) {
		t.FailNow()
	}
	defer client.Close()

	// 1. Fill Shard 0
	for i := 0; i < MaxActiveBufferCap; i++ {
		id := uint64(i) * 64
		_ = mp.Push(&Transaction{ID: id, Payload: []byte("fill")})
	}

	// 2. Send RPC Request that maps to Shard 0 (ID=0)
	// We expect NIL response because Server sends CommandID=0xFFFF which Client returns as nil body ?
	// Actually Client returns (packet[HeaderSize:], nil).
	// If Header.BodyLen is 0, it returns nil slice or empty slice.
	// Server logic: if error, respPayload is nil, bodyLen=0.

	resp, err := client.Send(0x01, []byte("overflow data"))

	assert.NoError(t, err)
	assert.Len(t, resp, 0) // Should be empty
}
