package rpc

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

type cancelNotifySink struct {
	mu     sync.Mutex
	frames []*StreamFrame
}

func (s *cancelNotifySink) PushRpcResponse(call *Call) error { return nil }
func (s *cancelNotifySink) PushRpcRequest(rpcRequest *RpcRequest) error { return nil }
func (s *cancelNotifySink) PushStreamFrame(frame *StreamFrame) error {
	s.mu.Lock()
	s.frames = append(s.frames, frame)
	s.mu.Unlock()
	return nil
}
func (s *cancelNotifySink) TryPushStreamFrame(frame *StreamFrame) error {
	return s.PushStreamFrame(frame)
}
func (s *cancelNotifySink) last() *StreamFrame {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.frames) == 0 {
		return nil
	}
	return s.frames[len(s.frames)-1]
}

func TestCancelStreamSessionNotifiesCaller(t *testing.T) {
	callSet := &CallSet{}
	callSet.Init()

	client := &Client{CallSet: callSet}
	handler := &RpcHandler{}
	sink := &cancelNotifySink{}
	handler.IRpcHandlerChannel = sink

	sc := client.newStreamCall(time.Minute, handler, "Svc.RPC_X")
	sc.chunkType = reflect.TypeOf(new(streamEchoReq))

	cancelStreamSession(sc.StreamId, client, context.Canceled)

	frame := sink.last()
	if frame == nil {
		t.Fatal("expected terminal frame")
	}
	if !frame.Final {
		t.Fatal("expected final frame")
	}
	if !errors.Is(frame.Err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", frame.Err)
	}

	handler.HandlerRpcStreamFrameCB(frame)
	if client.FindPendingStream(sc.StreamId) != nil {
		t.Fatal("stream should be removed from pending")
	}
}
