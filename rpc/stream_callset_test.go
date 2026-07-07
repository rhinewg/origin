package rpc

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestStreamTimeoutNotifiesCaller(t *testing.T) {
	callSet := &CallSet{}
	callSet.Init()

	handler := &RpcHandler{}
	sink := &cancelNotifySink{}
	handler.IRpcHandlerChannel = sink

	sc := MakeStreamCall()
	sc.StreamId = 99
	sc.ServiceMethod = "Svc.RPC_X"
	sc.TimeOut = 50 * time.Millisecond
	sc.rpcHandler = handler
	sc.chunkType = reflect.TypeOf(new(streamEchoReq))

	callSet.AddPendingStream(sc)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		frame := sink.last()
		if frame != nil && frame.Final {
			if !strings.Contains(frame.Err.Error(), "RPC stream takes more than") {
				t.Fatalf("unexpected timeout err: %v", frame.Err)
			}
			handler.HandlerRpcStreamFrameCB(frame)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("stream timeout not delivered")
}

func TestCleanPendingStreamDisconnect(t *testing.T) {
	callSet := &CallSet{}
	callSet.Init()

	handler := &RpcHandler{}
	sink := &cancelNotifySink{}
	handler.IRpcHandlerChannel = sink

	sc := MakeStreamCall()
	sc.StreamId = 100
	sc.ServiceMethod = "Svc.RPC_X"
	sc.TimeOut = time.Minute
	sc.rpcHandler = handler

	callSet.AddPendingStream(sc)
	callSet.cleanPending()

	frame := sink.last()
	if frame == nil || !frame.Final {
		t.Fatal("expected disconnect terminal frame")
	}
	if frame.Err == nil || frame.Err.Error() != "node is disconnect" {
		t.Fatalf("unexpected err: %v", frame.Err)
	}
}

func TestTouchPendingStreamResetsTimer(t *testing.T) {
	callSet := &CallSet{}
	callSet.Init()

	sc := MakeStreamCall()
	sc.StreamId = 101
	sc.TimeOut = 200 * time.Millisecond
	callSet.AddPendingStream(sc)

	time.Sleep(100 * time.Millisecond)
	callSet.TouchPendingStream(sc.StreamId)
	time.Sleep(150 * time.Millisecond)
	if callSet.FindPendingStream(sc.StreamId) == nil {
		t.Fatal("stream should still be pending after touch")
	}
}
