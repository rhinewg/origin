package rpc

import (
	"reflect"
	"testing"
	"time"
)

func TestStreamRegistryDeliverLocal(t *testing.T) {
	sc := MakeStreamCall()
	sc.StreamId = 42
	sc.chunkType = reflect.TypeOf(new(streamEchoReq))

	handler := &RpcHandler{}
	delivered := make(chan *StreamFrame, 1)
	handler.IRpcHandlerChannel = &streamFrameSink{frameCh: delivered}

	globalStreamRegistry.registerCaller(sc.StreamId, sc, handler)

	payload, err := (&JsonProcessor{}).Marshal(&streamEchoReq{Input: "ping"})
	if err != nil {
		t.Fatal(err)
	}

	if err := globalStreamRegistry.deliverLocal(sc.StreamId, payload, 1, false, NilError, sc.chunkType); err != nil {
		t.Fatalf("deliverLocal: %v", err)
	}

	select {
	case frame := <-delivered:
		if frame.Chunk == nil {
			t.Fatal("expected chunk")
		}
		got := frame.Chunk.(*streamEchoReq)
		if got.Input != "ping" {
			t.Fatalf("got %q want ping", got.Input)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for frame")
	}

	globalStreamRegistry.remove(sc.StreamId)
	ReleaseStreamCall(sc)
}

type streamEchoReq struct {
	Input string `json:"input"`
}

type streamFrameSink struct {
	frameCh chan *StreamFrame
}

func (s *streamFrameSink) PushRpcResponse(call *Call) error {
	return nil
}

func (s *streamFrameSink) PushRpcRequest(rpcRequest *RpcRequest) error {
	return nil
}

func (s *streamFrameSink) PushStreamFrame(frame *StreamFrame) error {
	s.frameCh <- frame
	return nil
}

func (s *streamFrameSink) TryPushStreamFrame(frame *StreamFrame) error {
	select {
	case s.frameCh <- frame:
		return nil
	default:
		return ErrStreamBackpressure
	}
}
