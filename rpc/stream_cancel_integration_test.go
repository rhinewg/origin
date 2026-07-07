package rpc_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/duanhf2012/origin/v2/rpc"
	"github.com/duanhf2012/origin/v2/service"
)

type streamSlowService struct {
	service.Service
}

func (s *streamSlowService) RPC_WaitCancel(stream rpc.StreamResponder, req *StreamEchoReq) error {
	<-stream.Context().Done()
	return stream.Close(stream.Context().Err())
}

func TestCancelStreamLocalAsync(t *testing.T) {
	_, caller, cleanup := setupLocalStreamHarnessWithProvider(t, &streamSlowService{}, "StreamSlowService")
	defer cleanup()

	done := make(chan error, 1)
	cancel, err := caller.GetRpcHandler().AsyncStreamCall(
		"StreamSlowService.RPC_WaitCancel",
		&StreamEchoReq{Input: "x"},
		func(resp *StreamEchoReq, err error) {
			done <- err
		},
	)
	if err != nil {
		t.Fatalf("AsyncStreamCall: %v", err)
	}

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel callback timeout")
	}
}

func TestCancelStreamLocalSync(t *testing.T) {
	_, caller, cleanup := setupLocalStreamHarnessWithProvider(t, &streamSlowService{}, "StreamSlowService")
	defer cleanup()

	ch, cancelFn, err := caller.GetRpcHandler().StreamCallWithTimeout(
		time.Minute,
		"StreamSlowService.RPC_WaitCancel",
		&StreamEchoReq{},
		new(StreamEchoReq),
	)
	if err != nil {
		t.Fatalf("StreamCallWithTimeout: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	cancelFn()

	select {
	case item, ok := <-ch:
		if !ok {
			break
		}
		if item.Err != nil && !errors.Is(item.Err, context.Canceled) && item.Err != io.EOF {
			t.Fatalf("expected cancel or EOF, got %v", item.Err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sync cancel timeout")
	}
}

func setupLocalStreamHarnessWithProvider(t *testing.T, provider service.IService, providerName string) (service.IService, *service.Service, func()) {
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

	provider.SetName(providerName)
	provider.Init(provider, getClient, getServer, nil)

	caller := &service.Service{}
	caller.SetName("StreamCaller")
	caller.Init(caller, getClient, getServer, nil)

	finder.handlers[provider.GetName()] = provider.GetRpcHandler()
	finder.handlers[caller.GetName()] = caller.GetRpcHandler()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		provider.Start()
	}()
	go func() {
		defer wg.Done()
		caller.Start()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for provider.GetServiceEventChannelNum() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	return provider, caller, func() {
		provider.Stop()
		caller.Stop()
		wg.Wait()
	}
}
