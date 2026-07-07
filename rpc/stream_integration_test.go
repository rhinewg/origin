package rpc_test

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/duanhf2012/origin/v2/rpc"
	"github.com/duanhf2012/origin/v2/service"
)

type StreamEchoReq struct {
	Input string `json:"input"`
}

type streamEchoService struct {
	service.Service
}

func (s *streamEchoService) RPC_EchoStream(stream rpc.StreamResponder, req *StreamEchoReq) error {
	if req == nil {
		return stream.Close(nil)
	}
	if err := stream.Send(&StreamEchoReq{Input: req.Input}); err != nil {
		return err
	}
	return stream.Close(nil)
}

type streamTestFinder struct {
	handlers map[string]rpc.IRpcHandler
}

func (f *streamTestFinder) FindRpcHandler(name string) rpc.IRpcHandler {
	return f.handlers[name]
}

type streamTestServer struct {
	rpc.BaseServer
}

func (s *streamTestServer) Start() error { return nil }
func (s *streamTestServer) Stop()        {}

func setupLocalStreamHarness(t *testing.T) (*streamEchoService, *service.Service, func()) {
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

	echo := &streamEchoService{}
	echo.SetName("StreamEchoService")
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

	return echo, caller, func() {
		echo.Stop()
		caller.Stop()
		wg.Wait()
	}
}

func TestAsyncStreamCallLocal(t *testing.T) {
	_, caller, cleanup := setupLocalStreamHarness(t)
	defer cleanup()

	var chunks []string
	done := make(chan struct{})

	_, err := caller.GetRpcHandler().AsyncStreamCall(
		"StreamEchoService.RPC_EchoStream",
		&StreamEchoReq{Input: "hi"},
		func(resp *StreamEchoReq, err error) {
			if err != nil {
				if err == io.EOF {
					close(done)
					return
				}
				t.Errorf("stream callback error: %v", err)
				close(done)
				return
			}
			if resp != nil {
				chunks = append(chunks, resp.Input)
			}
		},
	)
	if err != nil {
		t.Fatalf("AsyncStreamCall init: %v", err)
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream timeout")
	}

	if len(chunks) != 1 || chunks[0] != "hi" {
		t.Fatalf("unexpected chunks: %#v", chunks)
	}
}

func TestStreamCallLocal(t *testing.T) {
	_, caller, cleanup := setupLocalStreamHarness(t)
	defer cleanup()

	type result struct {
		chunks []string
		err    error
	}
	out := make(chan result, 1)

	go func() {
		var r result
		ch, err := caller.GetRpcHandler().StreamCall(
			context.Background(),
			"StreamEchoService.RPC_EchoStream",
			&StreamEchoReq{Input: "sync"},
			new(StreamEchoReq),
		)
		if err != nil {
			r.err = err
			out <- r
			return
		}
		for item := range ch {
			if item.Err != nil {
				if item.Err != io.EOF {
					r.err = item.Err
				}
				break
			}
			if c, ok := item.Chunk.(*StreamEchoReq); ok && c != nil {
				r.chunks = append(r.chunks, c.Input)
			}
		}
		out <- r
	}()

	select {
	case r := <-out:
		if r.err != nil {
			t.Fatalf("StreamCall error: %v", r.err)
		}
		if len(r.chunks) != 1 || r.chunks[0] != "sync" {
			t.Fatalf("unexpected chunks: %#v", r.chunks)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stream timeout")
	}
}
