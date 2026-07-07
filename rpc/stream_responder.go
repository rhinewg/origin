package rpc

import (
	"context"
	"reflect"
	"sync/atomic"
)

// StreamResponder is implemented by Origin for streaming RPC handlers.
type StreamResponder interface {
	StreamID() uint64
	Send(chunk interface{}) error
	Close(err error) error
	Context() context.Context
}

type streamWriter func(processor IRpcProcessor, streamId uint64, frameType RpcFrameType, chunkIndex uint32, final bool, payload []byte, rpcError RpcError) error

type serverStreamResponder struct {
	streamId   uint64
	ctx        context.Context
	cancel     context.CancelFunc
	handler    *RpcHandler
	processor  IRpcProcessor
	connTag    string
	writer     streamWriter
	chunkIndex uint32
	closed     int32
	pendingOutbound int32
}

func newServerStreamResponder(streamId uint64, ctx context.Context, cancel context.CancelFunc, handler *RpcHandler, processor IRpcProcessor, connTag string, writer streamWriter) *serverStreamResponder {
	return &serverStreamResponder{
		streamId:  streamId,
		ctx:       ctx,
		cancel:    cancel,
		handler:   handler,
		processor: processor,
		connTag:   connTag,
		writer:    writer,
	}
}

func (r *serverStreamResponder) StreamID() uint64 {
	return r.streamId
}

func (r *serverStreamResponder) Context() context.Context {
	return r.ctx
}

func (r *serverStreamResponder) Send(chunk interface{}) error {
	if chunk == nil {
		return nil
	}
	if atomic.LoadInt32(&r.closed) != 0 {
		return ErrStreamClosed
	}
	select {
	case <-r.ctx.Done():
		return r.ctx.Err()
	default:
	}

	if err := r.acquireOutboundSlot(); err != nil {
		return err
	}

	_, proc := GetProcessorType(chunk)
	payload, err := proc.Marshal(chunk)
	if err != nil {
		r.releaseOutboundSlot()
		return err
	}

	nextIndex := r.chunkIndex + 1
	if err := r.deliver(FrameStreamChunk, nextIndex, false, payload, NilError); err != nil {
		r.releaseOutboundSlot()
		return err
	}
	r.chunkIndex = nextIndex
	return nil
}

func (r *serverStreamResponder) acquireOutboundSlot() error {
	limit := atomic.LoadInt32(&StreamBackpressureLimit)
	if limit <= 0 {
		limit = DefaultStreamBackpressureLimit
	}
	if atomic.LoadInt32(&r.pendingOutbound) >= limit {
		return ErrStreamBackpressure
	}
	atomic.AddInt32(&r.pendingOutbound, 1)
	return nil
}

func (r *serverStreamResponder) releaseOutboundSlot() {
	for {
		cur := atomic.LoadInt32(&r.pendingOutbound)
		if cur <= 0 {
			return
		}
		if atomic.CompareAndSwapInt32(&r.pendingOutbound, cur, cur-1) {
			return
		}
	}
}

func (r *serverStreamResponder) Close(err error) error {
	if !atomic.CompareAndSwapInt32(&r.closed, 0, 1) {
		return nil
	}
	if r.cancel != nil {
		defer r.cancel()
	}

	rpcErr := NilError
	frameType := FrameStreamClose
	if err != nil {
		rpcErr = ConvertError(err)
		frameType = FrameStreamError
	}
	_ = r.deliver(frameType, r.chunkIndex+1, true, nil, rpcErr)
	atomic.StoreInt32(&r.pendingOutbound, 0)
	globalStreamRegistry.remove(r.streamId)
	return nil
}

func (r *serverStreamResponder) deliver(frameType RpcFrameType, chunkIndex uint32, final bool, payload []byte, rpcErr RpcError) error {
	if r.writer != nil {
		err := r.writer(r.processor, r.streamId, frameType, chunkIndex, final, payload, rpcErr)
		if err != nil && frameType == FrameStreamChunk {
			return err
		}
		return nil
	}

	var chunkType reflect.Type
	if sess := globalStreamRegistry.get(r.streamId); sess != nil && sess.callerStream != nil {
		chunkType = sess.callerStream.chunkType
	}
	return globalStreamRegistry.deliverLocal(r.streamId, payload, chunkIndex, final, rpcErr, chunkType)
}
