package rpc

import (
	"context"
	"reflect"
	"sync"
)

type streamSession struct {
	streamId      uint64
	callerStream  *StreamCall
	callerHandler IRpcHandler
	cancel        context.CancelFunc
	responder     *serverStreamResponder
	closed        int32
}

type streamRegistry struct {
	mu       sync.RWMutex
	sessions map[uint64]*streamSession
}

var globalStreamRegistry = streamRegistry{
	sessions: make(map[uint64]*streamSession),
}

func (r *streamRegistry) registerCaller(streamId uint64, sc *StreamCall, caller IRpcHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessions[streamId] = &streamSession{
		streamId:      streamId,
		callerStream:  sc,
		callerHandler: caller,
	}
}

func (r *streamRegistry) attachServer(streamId uint64, cancel context.CancelFunc, responder *serverStreamResponder) *streamSession {
	r.mu.Lock()
	defer r.mu.Unlock()
	sess, ok := r.sessions[streamId]
	if !ok {
		sess = &streamSession{streamId: streamId}
		r.sessions[streamId] = sess
	}
	sess.cancel = cancel
	sess.responder = responder
	return sess
}

func (r *streamRegistry) releaseServerSendSlot(streamId uint64) {
	r.mu.RLock()
	sess := r.sessions[streamId]
	r.mu.RUnlock()
	if sess != nil && sess.responder != nil {
		sess.responder.releaseOutboundSlot()
	}
}

func (r *streamRegistry) get(streamId uint64) *streamSession {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sessions[streamId]
}

func (r *streamRegistry) remove(streamId uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sessions, streamId)
}

func (r *streamRegistry) deliverLocal(streamId uint64, payload []byte, chunkIndex uint32, final bool, rpcErr RpcError, chunkType reflect.Type) error {
	sess := r.get(streamId)
	if sess == nil || sess.callerStream == nil || sess.callerHandler == nil {
		return ErrStreamNotFound
	}

	var chunk interface{}
	if len(payload) > 0 && chunkType != nil && chunkType.Kind() == reflect.Ptr {
		chunk = reflect.New(chunkType.Elem()).Interface()
		_, processor := GetProcessorType(chunk)
		if err := processor.Unmarshal(payload, chunk); err != nil {
			return err
		}
	}

	var err error
	if len(rpcErr) > 0 {
		err = rpcErr
	}

	frame := &StreamFrame{
		StreamCall: sess.callerStream,
		Chunk:      chunk,
		Err:        err,
		Final:      final,
	}
	return pushStreamFrame(sess.callerHandler, sess.callerStream, frame)
}
