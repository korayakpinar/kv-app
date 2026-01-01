package rpc

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/panjf2000/gnet/v2"
	"github.com/panjf2000/gnet/v2/pkg/logging"
)

// RequestHandler is the function signature for the business logic.
// It receives the header and the raw payload (zero-copy).
// It returns a response payload or an error code.
// The payload is only valid during the call.
// RPCHandler defines the interface for handling RPC requests.
type RPCHandler interface {
	Handle(ctx context.Context, header Header, payload []byte) ([]byte, error)
}

// RequestHandlerFunc is an adapter to allow the use of ordinary functions as RPCHandler.
type RequestHandlerFunc func(ctx context.Context, header Header, payload []byte) ([]byte, error)

// Handle implements RPCHandler.
func (f RequestHandlerFunc) Handle(ctx context.Context, header Header, payload []byte) ([]byte, error) {
	return f(ctx, header, payload)
}

type Server struct {
	gnet.BuiltinEventEngine
	addr    string
	handler RPCHandler
	pool    *sync.Pool
	timeout time.Duration // Request processing timeout
}

func NewServer(addr string, handler RPCHandler) *Server {
	return &Server{
		addr:    addr,
		handler: handler,
		timeout: 50 * time.Millisecond,
		pool: &sync.Pool{
			New: func() interface{} {
				return make([]byte, 0, 1024)
			},
		},
	}
}

func (s *Server) Start() error {
	// Multicore=true is critical for high performance
	return gnet.Run(s, s.addr, gnet.WithMulticore(true), gnet.WithTCPKeepAlive(time.Minute*5), gnet.WithLogLevel(logging.ErrorLevel))
}

func (s *Server) OnBoot(eng gnet.Engine) (action gnet.Action) {
	fmt.Printf("RPC Server started on %s\n", s.addr)
	return
}

func (s *Server) OnTraffic(c gnet.Conn) (action gnet.Action) {
	for {
		// 1. Peek Header
		buf, _ := c.Peek(HeaderSize)
		if len(buf) < HeaderSize {
			return gnet.None
		}

		// 2. Decode Header to get BodyLen
		header := DecodeHeader(buf)

		// 3. Check if we have the full packet (Header + Body)
		// Usually packet size is HeaderSize + BodyLen.
		// Spec: "Body Len: Kendisinden sonra gelen verinin toplam uzunluğu" (BodyLen = Payload Length)
		totalLen := HeaderSize + int(header.BodyLen)

		if c.InboundBuffered() < totalLen {
			return gnet.None
		}

		// 4. Read full packet (Advance internal buffer)
		// We use Peek for the full content to get zero-copy access to the underlying buffer
		packet, _ := c.Peek(totalLen)

		// 5. Extract Payload (Zero-Copy)
		// packet[HeaderSize:] is the payload.
		// We can cast this directly if needed, or pass it as []byte.
		payload := packet[HeaderSize:]

		// 6. Call Handler
		ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
		respPayload, err := s.handler.Handle(ctx, header, payload)
		cancel() // Ensure context is canceled

		// 7. Write Response
		// Response format: Header + Body
		// We need to construct a response header.

		var commandID uint16 = header.CommandID
		if err != nil {
			// Error Protocol: 0xFFFF = Error
			commandID = 0xFFFF
			// In a real system we would map error to code
			// For now, send empty payload or specific error code
		}

		var respLen uint32
		if respPayload != nil {
			respLen = uint32(len(respPayload))
		}

		// Allocate buffer for response (Header + Payload)
		// Using sync.Pool
		respBuf := s.pool.Get().([]byte)
		requiredSize := HeaderSize + int(respLen)
		if cap(respBuf) < requiredSize {
			respBuf = make([]byte, requiredSize)
		} else {
			respBuf = respBuf[:requiredSize]
		}

		// Fill Response Header
		// Using same RequestID to match response
		respHeader := &Header{
			BodyLen:   respLen,
			RequestID: header.RequestID,
			CommandID: commandID,
		}

		EncodeHeader(respBuf, respHeader)
		copy(respBuf[HeaderSize:], respPayload)

		// Write to socket (Async)
		c.Write(respBuf)

		// Return buffer to pool
		s.pool.Put(respBuf)

		// 8. Discard processed data from input
		c.Discard(totalLen)
	}
}
