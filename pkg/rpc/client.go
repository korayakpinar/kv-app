package rpc

import (
	"fmt"
	"io"
	"net"
	"time"
)

type RPCClient interface {
	Send(commandID uint16, payload []byte) ([]byte, error)
	Close() error
}

type Client struct {
	addr     string
	pool     chan net.Conn
	poolSize int
	// Lock for creating new connections if pool is empty/invalid?
	// Actually we can just dial if pool is empty.
	dialTimeout time.Duration
}

func NewClient(addr string, poolSize int) (*Client, error) {
	c := &Client{
		addr:        addr,
		pool:        make(chan net.Conn, poolSize),
		poolSize:    poolSize,
		dialTimeout: 5 * time.Second,
	}

	// Pre-fill pool (optional, but good for "warmup")
	// For now, let's fill it lazily or start N connections.
	// Spec says: "başlangıçta N adet ... bağlantı açılacak"
	for i := 0; i < poolSize; i++ {
		conn, err := c.dial()
		if err != nil {
			// If we can't connect initially, maybe return error or minimal warning?
			// Let's return error to fail fast.
			// But maybe server isn't up yet.
			// Let's try best effort.
			return nil, fmt.Errorf("failed to initialize connection pool: %w", err)
		}
		c.pool <- conn
	}

	return c, nil
}

func (c *Client) dial() (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", c.addr, c.dialTimeout)
	if err != nil {
		return nil, err
	}
	// TCP_NODELAY is usually default true in Go, but good to ensure?
	// net.TCPConn allows setting it.
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		tcpConn.SetNoDelay(true)
		tcpConn.SetKeepAlive(true)
		tcpConn.SetKeepAlivePeriod(time.Minute * 5)
	}
	return conn, nil
}

func (c *Client) getConn() (net.Conn, error) {
	select {
	case conn := <-c.pool:
		return conn, nil
	default:
		// Pool is empty, create new one?
		// Or wait? HFT usually implies we shouldn't block indefinitely?
		// But if pool is empty, we must wait or create overflow.
		// Spec says "havuzda tutulacak".
		// Let's dial new if pool consumed, but maybe limit max?
		// If we create new one here, we should NOT put it back if pool is full.
		return c.dial()
	}
}

func (c *Client) releaseConn(conn net.Conn) {
	// If conn is broken, Close it.
	// This logic needs to be handled by caller or we verify conn state?
	// For now, assume good, put back.
	select {
	case c.pool <- conn:
	default:
		// Pool full, close it.
		conn.Close()
	}
}

// Send sends a request and waits for a response.
// It uses a connection from the pool.
func (c *Client) Send(commandID uint16, payload []byte) ([]byte, error) {
	conn, err := c.getConn()
	if err != nil {
		return nil, err
	}

	// Ensure we release conn separate from error
	// If there is an error, we might want to discard the connection instead of reusing.
	// Let's handle generic defer with check.
	var connErr error
	defer func() {
		if connErr != nil {
			conn.Close()
			// Try to replace it in background? Or just let pool refill naturally?
			// With our getConn logic, we dial if pool empty. So just discarding is fine.
		} else {
			c.releaseConn(conn)
		}
	}()

	// 1. Serialize Request
	// Header + Payload
	reqLen := uint32(len(payload))
	totalLen := HeaderSize + int(reqLen)

	// Allocating buffer for request
	// Optimization: sync.Pool for request buffers too?
	buf := make([]byte, totalLen)

	header := &Header{
		BodyLen:   reqLen,
		RequestID: 0, // Generate ID? For synchronous Send, we might not need it if we are blocking on conn.
		CommandID: commandID,
	}

	EncodeHeader(buf, header)
	copy(buf[HeaderSize:], payload)

	// 2. Write
	// Using TCP, we just write.
	cScanner := conn
	if _, err := cScanner.Write(buf); err != nil {
		connErr = err
		return nil, err
	}

	// 3. Read Response
	// Read Header first
	headerBuf := make([]byte, HeaderSize)
	if _, err := io.ReadFull(conn, headerBuf); err != nil {
		connErr = err
		return nil, err
	}

	respHeader := DecodeHeader(headerBuf)

	// Read Body
	if respHeader.BodyLen > 0 {
		respBody := make([]byte, respHeader.BodyLen)
		if _, err := io.ReadFull(conn, respBody); err != nil {
			connErr = err
			return nil, err
		}
		return respBody, nil
	}

	return nil, nil
}

func (c *Client) Close() error {
	close(c.pool)
	for conn := range c.pool {
		conn.Close()
	}
	return nil
}
