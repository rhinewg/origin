package rpc

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestStreamChunkIndexOutOfOrder(t *testing.T) {
	callSet := &CallSet{}
	callSet.Init()

	client := &Client{CallSet: callSet}
	handler := &RpcHandler{}
	sink := &cancelNotifySink{}
	handler.IRpcHandlerChannel = sink

	sc := client.newStreamCall(time.Minute, handler, "Svc.RPC_X")
	sc.chunkType = reflect.TypeOf(new(streamEchoReq))
	markStreamOpenAcked(sc)
	sc.lastChunkIndex = 2

	processor := &JsonProcessor{}
	req := &streamEchoReq{Input: "x"}
	payload, err := processor.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}

	resp := &RpcResponse{}
	resp.RpcResponseData = processor.MakeStreamResponse(sc.StreamId, RpcFrameType_FRAME_STREAM_CHUNK, 1, false, NilError, payload)

	if err := client.processStreamResponse(processor, resp); err != nil {
		t.Fatalf("processStreamResponse: %v", err)
	}

	frame := sink.last()
	if frame == nil || !errors.Is(frame.Err, ErrStreamOutOfOrder) {
		t.Fatalf("expected out-of-order error, got %#v", frame)
	}
}
