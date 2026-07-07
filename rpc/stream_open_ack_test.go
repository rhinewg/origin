package rpc_test

import (
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duanhf2012/origin/v2/rpc"
	"github.com/duanhf2012/origin/v2/service"
)

type streamAckService struct {
	service.Service
}

func (s *streamAckService) RPC_AckStream(stream rpc.StreamResponder, req *StreamEchoReq) error {
	if req == nil {
		return stream.Close(nil)
	}
	if err := stream.Send(&StreamEchoReq{Input: req.Input}); err != nil {
		return err
	}
	return stream.Close(nil)
}

func setupStreamAckHarness(t *testing.T) (*service.Service, func()) {
	t.Helper()

	callSet := &rpc.CallSet{}
	callSet.Init()

	finder := &streamTestFinder{handlers: make(map[string]rpc.IRpcHandler)}
	server := &streamTestServer{}
	server.InitBaseServer(0, finder)

	getServer := func() rpc.IServer { return server }
	getClient := func(nodeId string, serviceMethod string, filterRetire bool, clients []*rpc.Client) (error, []*rpc.Client) {
		_ = nodeId
		_ = serviceMethod
		_ = filterRetire
		return nil, append(clients, rpc.NewLClient("local", callSet))
	}

	echo := &streamAckService{}
	echo.SetName("StreamAckService")
	echo.Init(echo, getClient, getServer, nil)

	caller := &service.Service{}
	caller.SetName("StreamCaller")
	caller.Init(caller, getClient, getServer, nil)

	finder.handlers[echo.GetName()] = echo.GetRpcHandler()
	finder.handlers[caller.GetName()] = caller.GetRpcHandler()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		echo.Start()
	}()
	go func() {
		defer wg.Done()
		caller.Start()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for (echo.GetServiceEventChannelNum() == 0 || caller.GetServiceEventChannelNum() == 0) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	return caller, func() {
		echo.Stop()
		caller.Stop()
		wg.Wait()
	}
}

func TestStreamOpenAckLocal(t *testing.T) {
	caller, cleanup := setupStreamAckHarness(t)
	defer cleanup()

	done := make(chan struct{})
	var gotChunk int32
	_, err := caller.GetRpcHandler().AsyncStreamCall(
		"StreamAckService.RPC_AckStream",
		&StreamEchoReq{Input: "ack"},
		func(resp *StreamEchoReq, err error) {
			if err != nil {
				if err == io.EOF {
					close(done)
					return
				}
				t.Errorf("stream error: %v", err)
				close(done)
				return
			}
			if resp != nil && resp.Input == "ack" {
				atomic.StoreInt32(&gotChunk, 1)
			}
		},
	)
	if err != nil {
		t.Fatalf("AsyncStreamCall: %v", err)
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream timeout")
	}
	if atomic.LoadInt32(&gotChunk) != 1 {
		t.Fatal("expected chunk after open ack")
	}
}
