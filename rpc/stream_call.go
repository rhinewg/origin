package rpc

import (
	"context"
	"io"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/duanhf2012/origin/v2/util/sync"
)

// CancelStream cancels an in-flight streaming RPC.
type CancelStream func()

func emptyCancelStream() {}

const (
	DefaultStreamResultBuffer = 32
)

// StreamResult is one chunk or terminal signal from StreamCall.
type StreamResult struct {
	Chunk interface{}
	Err   error // io.EOF on successful close
}

// StreamCall tracks one client-side streaming RPC session.
type StreamCall struct {
	ref           bool
	StreamId      uint64
	ServiceMethod string
	TimeOut       time.Duration
	client        *Client
	rpcHandler    IRpcHandler
	callback      *reflect.Value
	chunkType     reflect.Type
	resultCh        chan StreamResult
	pendingOutbound int32
	lastChunkIndex  uint32
	openAcked       int32
	done            chan error
}

// StreamFrame delivers one chunk or a terminal signal to the caller service goroutine.
type StreamFrame struct {
	StreamCall *StreamCall
	Chunk      interface{}
	Err        error
	Final      bool
}

var streamCallPool = sync.NewPoolEx(make(chan sync.IPoolData, 10240), func() sync.IPoolData {
	return &StreamCall{done: make(chan error, 1)}
})

func MakeStreamCall() *StreamCall {
	return streamCallPool.Get().(*StreamCall)
}

func ReleaseStreamCall(sc *StreamCall) {
	streamCallPool.Put(sc)
}

func (sc *StreamCall) IsRef() bool {
	return sc.ref
}

func (sc *StreamCall) Ref() {
	sc.ref = true
}

func (sc *StreamCall) UnRef() {
	sc.ref = false
}

func (sc *StreamCall) Reset() {
	sc.Clear()
}

func (sc *StreamCall) Clear() *StreamCall {
	sc.StreamId = 0
	sc.ServiceMethod = ""
	sc.TimeOut = 0
	sc.client = nil
	sc.rpcHandler = nil
	sc.callback = nil
	sc.chunkType = nil
	sc.resultCh = nil
	sc.pendingOutbound = 0
	sc.lastChunkIndex = 0
	sc.openAcked = 0
	if len(sc.done) > 0 {
		sc.done = make(chan error, 1)
	}
	return sc
}

func (sc *StreamCall) Done() error {
	if sc.done == nil {
		return nil
	}
	err, ok := <-sc.done
	if !ok {
		return nil
	}
	return err
}

func (sc *StreamCall) finish(err error) {
	select {
	case sc.done <- err:
	default:
	}
}

func streamTerminalError(err error) error {
	if err == nil {
		return io.EOF
	}
	return err
}

func defaultStreamTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return time.Duration(DefaultRpcStreamTimeout) * time.Second
	}
	return d
}

func (sc *StreamCall) acquireOutboundSlot() error {
	if sc == nil {
		return ErrStreamNotFound
	}
	limit := atomic.LoadInt32(&StreamBackpressureLimit)
	if limit <= 0 {
		limit = DefaultStreamBackpressureLimit
	}
	if atomic.LoadInt32(&sc.pendingOutbound) >= limit {
		return ErrStreamBackpressure
	}
	if sc.resultCh != nil && len(sc.resultCh) >= cap(sc.resultCh) {
		return ErrStreamBackpressure
	}
	atomic.AddInt32(&sc.pendingOutbound, 1)
	return nil
}

func (sc *StreamCall) releaseOutboundSlot() {
	if sc == nil {
		return
	}
	for {
		cur := atomic.LoadInt32(&sc.pendingOutbound)
		if cur <= 0 {
			return
		}
		if atomic.CompareAndSwapInt32(&sc.pendingOutbound, cur, cur-1) {
			if sc.client != nil && sc.client.isLocalClient() {
				globalStreamRegistry.releaseServerSendSlot(sc.StreamId)
			} else if sc.client != nil {
				sc.client.sendStreamAck(sc.StreamId)
			}
			return
		}
	}
}

func streamTimeoutFromCtx(ctx context.Context) time.Duration {
	if ctx == nil {
		return time.Duration(DefaultRpcStreamTimeout) * time.Second
	}
	if deadline, ok := ctx.Deadline(); ok {
		if d := time.Until(deadline); d > 0 {
			return d
		}
		return 0
	}
	return time.Duration(DefaultRpcStreamTimeout) * time.Second
}
