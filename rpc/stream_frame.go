package rpc

import (
	"errors"
	"sync/atomic"
)

// Frame type aliases (generated enum: protorpc.pb.go / RpcFrameType).
const (
	FrameUnaryRequest  = RpcFrameType_FRAME_UNARY_REQUEST
	FrameUnaryResponse = RpcFrameType_FRAME_UNARY_RESPONSE
	FrameStreamOpen    = RpcFrameType_FRAME_STREAM_OPEN
	FrameStreamChunk   = RpcFrameType_FRAME_STREAM_CHUNK
	FrameStreamClose   = RpcFrameType_FRAME_STREAM_CLOSE
	FrameStreamCancel  = RpcFrameType_FRAME_STREAM_CANCEL
	FrameStreamError   = RpcFrameType_FRAME_STREAM_ERROR
	FrameStreamAck     = RpcFrameType_FRAME_STREAM_ACK
)

const (
	DefaultRpcStreamTimeout        = 5 * 60 // seconds; used when caller does not specify timeout
	DefaultStreamBackpressureLimit = DefaultStreamResultBuffer
)

// StreamBackpressureLimit is the max in-flight chunks per stream before Send returns ErrStreamBackpressure.
var StreamBackpressureLimit int32 = DefaultStreamBackpressureLimit

var (
	ErrStreamClosed     = errors.New("rpc stream closed")
	ErrStreamBackpressure = errors.New("rpc stream backpressure")
	ErrStreamNotFound     = errors.New("rpc stream not found")
	ErrStreamUnsupported  = errors.New("rpc stream unsupported")
	ErrStreamOutOfOrder   = errors.New("rpc stream chunk out of order")
)

var globalStreamSeq uint64

func generateStreamID() uint64 {
	return atomic.AddUint64(&globalStreamSeq, 1)
}

// StreamEnvelope is the on-wire payload when using RpcProcessorStream.
type StreamEnvelope struct {
	FrameType     RpcFrameType `json:"frame_type"`
	StreamId      uint64       `json:"stream_id"`
	ParentSeq     uint64       `json:"parent_seq,omitempty"`
	ServiceMethod string       `json:"service_method,omitempty"`
	ChunkIndex    uint32       `json:"chunk_index,omitempty"`
	Final         bool         `json:"final,omitempty"`
	Error         string       `json:"error,omitempty"`
	Payload       []byte       `json:"payload,omitempty"`
}
