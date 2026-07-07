package rpc_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/duanhf2012/origin/v2/rpc"
	"github.com/duanhf2012/origin/v2/service"
)

func startTCPRpcServer(t *testing.T, finder rpc.RpcHandleFinder) (addr string, stop func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()

	srv := &rpc.Server{}
	srv.Init(fmt.Sprintf("127.0.0.1:%d", port), 0, 0, finder)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("127.0.0.1:%d", port), func() { srv.Stop() }
}

func TestStreamCallCrossTCP(t *testing.T) {
	callSet := &rpc.CallSet{}
	callSet.Init()

	finder := &streamTestFinder{handlers: make(map[string]rpc.IRpcHandler)}
	serverAddr, stopServer := startTCPRpcServer(t, finder)
	defer stopServer()

	echo := &streamEchoService{}
	echo.SetName("StreamEchoService")
	echo.Init(echo, nil, nil, nil)
	finder.handlers[echo.GetName()] = echo.GetRpcHandler()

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

	deadline := time.Now().Add(3 * time.Second)
	for echo.GetServiceEventChannelNum() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	remoteClient := rpc.NewRClient("provider-node", serverAddr, 0, 0, callSet, noopRpcEvent)

	caller := &service.Service{}
	caller.SetName("StreamCaller")
	getClient := func(nodeId string, serviceMethod string, filterRetire bool, clients []*rpc.Client) (error, []*rpc.Client) {
		return nil, append(clients, remoteClient)
	}
	caller.Init(caller, getClient, func() rpc.IServer { return &streamTestServer{} }, nil)

	wg.Add(1)
	go func() {
		defer wg.Done()
		caller.Start()
	}()
	defer func() {
		caller.Stop()
		wg.Wait()
	}()

	for caller.GetServiceEventChannelNum() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	// wait for TCP connect
	deadlineConn := time.Now().Add(5 * time.Second)
	for !remoteClient.IsConnected() && time.Now().Before(deadlineConn) {
		time.Sleep(100 * time.Millisecond)
	}
	if !remoteClient.IsConnected() {
		t.Fatal("TCP rpc client not connected")
	}

	done := make(chan []string, 1)
	go func() {
		var chunks []string
		ch, err := caller.GetRpcHandler().StreamCall(
			context.Background(),
			"StreamEchoService.RPC_EchoStream",
			&StreamEchoReq{Input: "tcp"},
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
		if len(chunks) != 1 || chunks[0] != "tcp" {
			t.Fatalf("unexpected chunks: %#v", chunks)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cross TCP stream timeout")
	}
}
