package rpc

import (
	"errors"

	"github.com/duanhf2012/origin/v2/log"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type CallSet struct {
	pendingLock          sync.RWMutex
	startSeq             uint64
	pending              map[uint64]*Call
	pendingStreams       map[uint64]*StreamCall
	callRpcTimeout       time.Duration
	maxCheckCallRpcCount int

	callTimerHeap CallTimerHeap
	streamTimer     StreamCallTimer
}

func (cs *CallSet) Init() {
	cs.pendingLock.Lock()
	cs.callTimerHeap.Init()
	cs.streamTimer.Init()
	cs.pending = make(map[uint64]*Call, 4096)
	cs.pendingStreams = make(map[uint64]*StreamCall, 256)

	cs.maxCheckCallRpcCount = DefaultMaxCheckCallRpcCount
	cs.callRpcTimeout = DefaultRpcTimeout

	go cs.checkRpcCallTimeout()
	go RunStreamTimeoutWatcher(&cs.streamTimer, DefaultCheckRpcCallTimeoutInterval, cs.maxCheckCallRpcCount, cs.onStreamTimeout)
	cs.pendingLock.Unlock()
}

func (cs *CallSet) onStreamTimeout(streamId uint64) {
	cs.pendingLock.Lock()
	sc := cs.pendingStreams[streamId]
	if sc != nil {
		delete(cs.pendingStreams, streamId)
	}
	cs.pendingLock.Unlock()
	if sc == nil {
		return
	}
	strTimeout := strconv.FormatInt(int64(sc.TimeOut.Seconds()), 10)
	err := errors.New("RPC stream takes more than " + strTimeout + " seconds, method is " + sc.ServiceMethod)
	log.Error("stream call timeout", log.String("error", err.Error()))
	cs.makeStreamFail(sc, err)
}

func (cs *CallSet) makeCallFail(call *Call) {
	if call.callback != nil && call.callback.IsValid() {
		call.rpcHandler.PushRpcResponse(call)
	} else {
		call.done <- call
	}
}

func (cs *CallSet) makeStreamFail(sc *StreamCall, err error) {
	if sc == nil {
		return
	}
	frame := &StreamFrame{
		StreamCall: sc,
		Err:        err,
		Final:      true,
	}
	if sc.rpcHandler != nil {
		_ = sc.rpcHandler.PushStreamFrame(frame)
		return
	}
	sc.finish(err)
	ReleaseStreamCall(sc)
}

func (cs *CallSet) checkRpcCallTimeout() {
	for {
		time.Sleep(DefaultCheckRpcCallTimeoutInterval)
		for i := 0; i < cs.maxCheckCallRpcCount; i++ {
			cs.pendingLock.Lock()

			callSeq := cs.callTimerHeap.PopTimeout()
			if callSeq == 0 {
				cs.pendingLock.Unlock()
				break
			}

			pCall := cs.pending[callSeq]
			if pCall == nil {
				cs.pendingLock.Unlock()
				log.Error("call seq is not find", log.Uint64("seq", callSeq))
				continue
			}

			delete(cs.pending, callSeq)
			strTimeout := strconv.FormatInt(int64(pCall.TimeOut.Seconds()), 10)
			pCall.Err = errors.New("RPC call takes more than " + strTimeout + " seconds,method is " + pCall.ServiceMethod)
			log.Error("call timeout", log.String("error", pCall.Err.Error()))
			cs.makeCallFail(pCall)
			cs.pendingLock.Unlock()
		}
	}
}

func (cs *CallSet) AddPending(call *Call) {
	cs.pendingLock.Lock()

	if call.Seq == 0 {
		cs.pendingLock.Unlock()
		log.StackError("call is error.")
		return
	}

	cs.pending[call.Seq] = call
	cs.callTimerHeap.AddTimer(call.Seq, call.TimeOut)

	cs.pendingLock.Unlock()
}

func (cs *CallSet) AddPendingStream(sc *StreamCall) {
	cs.pendingLock.Lock()
	if sc.StreamId == 0 {
		cs.pendingLock.Unlock()
		log.StackError("stream call id is zero")
		return
	}
	cs.pendingStreams[sc.StreamId] = sc
	timeout := sc.TimeOut
	cs.pendingLock.Unlock()
	cs.streamTimer.Add(sc.StreamId, timeout)
}

// TouchPendingStream resets the stream idle timeout (sliding window per chunk).
func (cs *CallSet) TouchPendingStream(streamId uint64) {
	if streamId == 0 {
		return
	}
	cs.pendingLock.Lock()
	sc, ok := cs.pendingStreams[streamId]
	timeout := time.Duration(0)
	if ok {
		timeout = sc.TimeOut
	}
	cs.pendingLock.Unlock()
	if ok {
		cs.streamTimer.Touch(streamId, timeout)
	}
}

func (cs *CallSet) RemovePending(seq uint64) *Call {
	if seq == 0 {
		return nil
	}
	cs.pendingLock.Lock()
	call := cs.removePending(seq)
	cs.pendingLock.Unlock()
	return call
}

func (cs *CallSet) RemovePendingStream(streamId uint64) *StreamCall {
	if streamId == 0 {
		return nil
	}
	cs.pendingLock.Lock()
	sc, ok := cs.pendingStreams[streamId]
	if ok {
		cs.streamTimer.Remove(streamId)
		delete(cs.pendingStreams, streamId)
	}
	cs.pendingLock.Unlock()
	return sc
}

func (cs *CallSet) removePending(seq uint64) *Call {
	v, ok := cs.pending[seq]
	if ok == false {
		return nil
	}

	cs.callTimerHeap.Cancel(seq)
	delete(cs.pending, seq)
	return v
}

func (cs *CallSet) FindPending(seq uint64) (pCall *Call) {
	if seq == 0 {
		return nil
	}

	cs.pendingLock.Lock()
	pCall = cs.pending[seq]
	cs.pendingLock.Unlock()

	return pCall
}

func (cs *CallSet) FindPendingStream(streamId uint64) *StreamCall {
	if streamId == 0 {
		return nil
	}
	cs.pendingLock.Lock()
	sc := cs.pendingStreams[streamId]
	cs.pendingLock.Unlock()
	return sc
}

func (cs *CallSet) cleanPending() {
	cs.pendingLock.Lock()
	for {
		callSeq := cs.callTimerHeap.PopFirst()
		if callSeq == 0 {
			break
		}
		pCall := cs.pending[callSeq]
		if pCall == nil {
			log.Error("call Seq is not find", log.Uint64("seq", callSeq))
			continue
		}

		delete(cs.pending, callSeq)
		pCall.Err = errors.New("node is disconnect ")
		cs.makeCallFail(pCall)
	}

	for streamId, sc := range cs.pendingStreams {
		cs.streamTimer.Remove(streamId)
		delete(cs.pendingStreams, streamId)
		cs.makeStreamFail(sc, errors.New("node is disconnect"))
	}

	cs.pendingLock.Unlock()
}

func (cs *CallSet) generateSeq() uint64 {
	return atomic.AddUint64(&cs.startSeq, 1)
}
