package rpc

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRPCIntegration(t *testing.T) {
	// 1. Start Server
	serverAddr := "tcp://127.0.0.1:9091"
	clientAddr := "127.0.0.1:9091"

	// Echo Handler
	handler := func(ctx context.Context, header Header, payload []byte) ([]byte, error) {
		// Verify Header
		if header.CommandID != 0x99 {
			return nil, fmt.Errorf("unexpected command ID: %x", header.CommandID)
		}

		// Return payload as is (Echo)
		return payload, nil
	}

	server := NewServer(serverAddr, RequestHandlerFunc(handler))
	go func() {
		if err := server.Start(); err != nil {
			t.Logf("Server returned: %v", err)
		}
	}()

	// Wait for server to boot
	time.Sleep(100 * time.Millisecond)

	// 2. Start Client
	client, err := NewClient(clientAddr, 5) // Pool size 5
	assert.NoError(t, err)

	// 3. Send Requests
	payload := []byte("Hello RPC World")
	resp, err := client.Send(0x99, payload)
	assert.NoError(t, err)
	assert.Equal(t, payload, resp)

	// 4. Concurrency Test
	// Send 100 requests in parallel
	count := 100
	errChan := make(chan error, count)

	for i := 0; i < count; i++ {
		go func(idx int) {
			p := []byte(fmt.Sprintf("Payload-%d", idx))
			r, e := client.Send(0x99, p)
			if e != nil {
				errChan <- e
				return
			}
			if !bytes.Equal(p, r) {
				errChan <- fmt.Errorf("mismatch: expected %s, got %s", p, r)
				return
			}
			errChan <- nil
		}(i)
	}

	for i := 0; i < count; i++ {
		err := <-errChan
		assert.NoError(t, err)
	}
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

func BenchmarkRPC(b *testing.B) {
	// Find free port
	port, err := getFreePort()
	if err != nil {
		b.Fatal(err)
	}

	// 1. Start Server
	serverAddr := fmt.Sprintf("tcp://127.0.0.1:%d", port)
	clientAddr := fmt.Sprintf("127.0.0.1:%d", port)

	handler := func(ctx context.Context, header Header, payload []byte) ([]byte, error) {
		return payload, nil
	}

	server := NewServer(serverAddr, RequestHandlerFunc(handler))
	go server.Start()
	time.Sleep(100 * time.Millisecond)

	// 2. Start Client
	client, err := NewClient(clientAddr, 10)
	if err != nil {
		b.Fatal(err)
	}

	payload := []byte("BenchmarkPayload")

	b.ResetTimer()
	b.ReportAllocs()
	b.SetBytes(int64(len(payload) + HeaderSize))

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := client.Send(0x01, payload)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
