package rpc_test

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/duanhf2012/origin/v2/rpc"
	"github.com/duanhf2012/origin/v2/service"
	"github.com/nats-io/nats-server/v2/test"
)

func startEmbeddedNats(t *testing.T) (url string, shutdown func()) {
	t.Helper()
	opts := test.DefaultTestOptions
	opts.Port = -1
	s := test.RunServer(&opts)
	return s.ClientURL(), func() { s.Shutdown() }
}

func TestStreamCallCrossNATS(t *testing.T) {
	natsURL, stopNats := startEmbeddedNats(t)
	defer stopNats()

	callSet := &rpc.CallSet{}
	callSet.Init()

	finder := &streamTestFinder{handlers: make(map[string]rpc.IRpcHandler)}

	echo := &streamEchoService{}
	echo.SetName("StreamEchoService")
	echo.Init(echo, nil, nil, nil)
	finder.handlers[echo.GetName()] = echo.GetRpcHandler()

	providerRN := &rpc.RpcNats{}
	providerRN.Init(natsURL, false, "provider-node", 0, finder, noopRpcEvent)
	if err := providerRN.Start(); err != nil {
		t.Fatal(err)
	}
	defer providerRN.Stop()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		echo.Start()
	}()
	defer func() {
		echo.Stop()
		wg.Wait()
	}()

	callerRN := &rpc.RpcNats{}
	callerRN.Init(natsURL, false, "caller-node", 0, nil, noopRpcEvent)
	if err := callerRN.Start(); err != nil {
		t.Fatal(err)
	}
	defer callerRN.Stop()

	remoteClient := callerRN.NewNatsClient("provider-node", "caller-node", callSet, noopRpcEvent)

	caller := &service.Service{}
	caller.SetName("StreamCaller")
	getClient := func(nodeId string, serviceMethod string, filterRetire bool, clients []*rpc.Client) (error, []*rpc.Client) {
		return nil, append(clients, remoteClient)
	}
	caller.Init(caller, getClient, func() rpc.IServer { return &providerRN.NatsServer }, nil)

	wg.Add(1)
	go func() {
		defer wg.Done()
		caller.Start()
	}()
	defer func() {
		caller.Stop()
		wg.Wait()
	}()

	deadline := time.Now().Add(5 * time.Second)
	for (echo.GetServiceEventChannelNum() == 0 || caller.GetServiceEventChannelNum() == 0) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	time.Sleep(300 * time.Millisecond)

	done := make(chan []string, 1)
	go func() {
		var chunks []string
		ch, err := caller.GetRpcHandler().StreamCall(
			context.Background(),
			"StreamEchoService.RPC_EchoStream",
			&StreamEchoReq{Input: "nats"},
			new(StreamEchoReq),
		)
		if err != nil {
			done <- nil
			return
		}
		for item := range ch {
			if item.Err != nil {
				if item.Err == io.EOF {
					break
				}
				done <- nil
				return
			}
			if c, ok := item.Chunk.(*StreamEchoReq); ok && c != nil {
				chunks = append(chunks, c.Input)
			}
		}
		done <- chunks
	}()

	select {
	case chunks := <-done:
		if len(chunks) != 1 || chunks[0] != "nats" {
			t.Fatalf("unexpected chunks: %#v", chunks)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("cross NATS stream timeout")
	}
}
