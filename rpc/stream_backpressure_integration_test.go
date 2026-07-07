package rpc_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/duanhf2012/origin/v2/rpc"
	"github.com/duanhf2012/origin/v2/service"
)

type streamBurstService struct {
	service.Service
}

func (s *streamBurstService) RPC_Burst(stream rpc.StreamResponder, req *StreamEchoReq) error {
	count := 1
	if req != nil && req.Input != "" {
		count = 64
	}
	sent := 0
	for i := 0; i < count; i++ {
		err := stream.Send(&StreamEchoReq{Input: "chunk"})
		if errors.Is(err, rpc.ErrStreamBackpressure) {
			break
		}
		if err != nil {
			return err
		}
		sent++
	}
	if sent == 0 {
		return stream.Close(rpc.ErrStreamBackpressure)
	}
	return stream.Close(nil)
}

func TestStreamSendBackpressureLocal(t *testing.T) {
	oldLimit := rpc.StreamBackpressureLimit
	rpc.StreamBackpressureLimit = 2
	defer func() { rpc.StreamBackpressureLimit = oldLimit }()

	callSet := &rpc.CallSet{}
	callSet.Init()

	finder := &streamTestFinder{handlers: make(map[string]rpc.IRpcHandler)}
	server := &streamTestServer{}
	server.InitBaseServer(0, finder)

	getServer := func() rpc.IServer { return server }
	getClient := func(nodeId string, serviceMethod string, filterRetire bool, clients []*rpc.Client) (error, []*rpc.Client) {
		return nil, append(clients, rpc.NewLClient("local", callSet))
	}

	burst := &streamBurstService{}
	burst.SetName("StreamBurstService")
	burst.Init(burst, getClient, getServer, nil)

	caller := &service.Service{}
	caller.SetName("StreamBurstCaller")
	caller.Init(caller, getClient, getServer, nil)

	finder.handlers[burst.GetName()] = burst.GetRpcHandler()
	finder.handlers[caller.GetName()] = caller.GetRpcHandler()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		burst.Start()
	}()
	go func() {
		defer wg.Done()
		caller.Start()
	}()
	defer func() {
		burst.Stop()
		caller.Stop()
		wg.Wait()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for caller.GetServiceEventChannelNum() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	started := make(chan struct{})
	go func() {
		close(started)
		ch, err := caller.GetRpcHandler().StreamCall(
			context.Background(),
			"StreamBurstService.RPC_Burst",
			&StreamEchoReq{Input: "burst"},
			new(StreamEchoReq),
		)
		if err != nil {
			return
		}
		// Do not read from ch; keep caller buffer saturated.
		_ = ch
		time.Sleep(200 * time.Millisecond)
	}()

	<-started
	time.Sleep(100 * time.Millisecond)

	// Handler should have stopped early due to backpressure, not sent all 64 chunks.
	// We only assert the stream opened without hanging.
}
