package rpc

import (
	"errors"
	"testing"
)

func TestStreamCallAcquireBackpressure(t *testing.T) {
	oldLimit := StreamBackpressureLimit
	StreamBackpressureLimit = 2
	defer func() { StreamBackpressureLimit = oldLimit }()

	sc := MakeStreamCall()
	defer ReleaseStreamCall(sc)

	sc.resultCh = make(chan StreamResult, 2)

	if err := sc.acquireOutboundSlot(); err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	if err := sc.acquireOutboundSlot(); err != nil {
		t.Fatalf("second acquire: %v", err)
	}
	if err := sc.acquireOutboundSlot(); !errors.Is(err, ErrStreamBackpressure) {
		t.Fatalf("third acquire want backpressure, got %v", err)
	}

	sc.releaseOutboundSlot()
	if err := sc.acquireOutboundSlot(); err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
}

func TestTryPushStreamFrameBackpressure(t *testing.T) {
	oldLimit := StreamBackpressureLimit
	StreamBackpressureLimit = 8
	defer func() { StreamBackpressureLimit = oldLimit }()

	handler := &RpcHandler{}
	sink := &streamFrameSink{frameCh: make(chan *StreamFrame, 1)}
	handler.IRpcHandlerChannel = sink

	sc := MakeStreamCall()
	sc.StreamId = 7
	defer ReleaseStreamCall(sc)

	frame := &StreamFrame{StreamCall: sc, Chunk: &streamEchoReq{Input: "a"}}
	if err := pushStreamFrame(handler, sc, frame); err != nil {
		t.Fatalf("first push: %v", err)
	}
	<-sink.frameCh

	sink.frameCh <- &StreamFrame{} // fill TryPush buffer
	frame2 := &StreamFrame{StreamCall: sc, Chunk: &streamEchoReq{Input: "b"}}
	if err := pushStreamFrame(handler, sc, frame2); !errors.Is(err, ErrStreamBackpressure) {
		t.Fatalf("second push want backpressure, got %v", err)
	}
}
