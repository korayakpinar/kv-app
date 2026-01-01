package rpc

import (
	"encoding/binary"
	"errors"
	"unsafe"
)

const (
	HeaderSize    = 10 // 4 (BodyLen) + 4 (RequestID) + 2 (CommandID)
	BodyLenSize   = 4
	RequestIDSize = 4
	CommandIDSize = 2

	// Offsets
	BodyLenOffset   = 0
	RequestIDOffset = BodyLenSize
	CommandIDOffset = BodyLenSize + RequestIDSize
)

var (
	ErrIncompletePacket = errors.New("incomplete packet")
)

// Header represents the fixed-size header of our RPC protocol.
// Layout:
// | BodyLen (4) | RequestID (4) | CommandID (2) |
// Note: This struct is used for holding values, not for direct casting due to potential padding in Go.
type Header struct {
	BodyLen   uint32
	RequestID uint32
	CommandID uint16
}

// EncodeHeader writes the header to the dst byte slice.
// dst must be at least HeaderSize bytes long.
func EncodeHeader(dst []byte, h *Header) {
	_ = dst[HeaderSize-1] // bounds check elimination
	binary.LittleEndian.PutUint32(dst[BodyLenOffset:], h.BodyLen)
	binary.LittleEndian.PutUint32(dst[RequestIDOffset:], h.RequestID)
	binary.LittleEndian.PutUint16(dst[CommandIDOffset:], h.CommandID)
}

// DecodeHeader reads the header from the src byte slice.
// src must be at least HeaderSize bytes long.
func DecodeHeader(src []byte) Header {
	_ = src[HeaderSize-1] // bounds check elimination
	return Header{
		BodyLen:   binary.LittleEndian.Uint32(src[BodyLenOffset:]),
		RequestID: binary.LittleEndian.Uint32(src[RequestIDOffset:]),
		CommandID: binary.LittleEndian.Uint16(src[CommandIDOffset:]),
	}
}

// UnsafeCastPayload casts a byte slice directly to a struct pointer.
// T must be a struct with a memory layout matching the wire format (packed, little endian).
// CAUTION: This refers to memory directly in the slice. Do not modify if the slice is read-only.
// Do not use the result after the slice has been modified or freed.
func UnsafeCastPayload[T any](src []byte) *T {
	return (*T)(unsafe.Pointer(&src[0]))
}
