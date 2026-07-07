package rpc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestServerStreamResponderBackpressure(t *testing.T) {
	oldLimit := StreamBackpressureLimit
	StreamBackpressureLimit = 1
	defer func() { StreamBackpressureLimit = oldLimit }()

	var written int32
	r := &serverStreamResponder{
		streamId: 1,
		ctx:      context.Background(),
		writer: func(processor IRpcProcessor, streamId uint64, frameType RpcFrameType, chunkIndex uint32, final bool, payload []byte, rpcErr RpcError) error {
			atomic.AddInt32(&written, 1)
			return nil
		},
	}

	if err := r.Send(&struct{ X int }{1}); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if err := r.Send(&struct{ X int }{2}); !errors.Is(err, ErrStreamBackpressure) {
		t.Fatalf("expected backpressure, got %v", err)
	}

	r.releaseOutboundSlot()
	if err := r.Send(&struct{ X int }{3}); err != nil {
		t.Fatalf("send after release: %v", err)
	}
}
