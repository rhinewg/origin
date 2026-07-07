package rpc

import (
	"context"
)

// notifyStreamTerminal delivers a final frame to the caller service (async callback or StreamCall channel).
func notifyStreamTerminal(sc *StreamCall, err error) {
	if sc == nil || sc.rpcHandler == nil {
		return
	}
	if err == nil {
		err = context.Canceled
	}
	frame := &StreamFrame{
		StreamCall: sc,
		Err:        err,
		Final:      true,
	}
	_ = sc.rpcHandler.PushStreamFrame(frame)
}

func cancelStreamSession(streamId uint64, client *Client, reason error) {
	sess := globalStreamRegistry.get(streamId)
	if sess != nil && sess.cancel != nil {
		sess.cancel()
	}

	var sc *StreamCall
	if client != nil {
		sc = client.FindPendingStream(streamId)
	}
	if sc == nil && sess != nil {
		sc = sess.callerStream
	}
	if sc != nil {
		notifyStreamTerminal(sc, reason)
	}
	globalStreamRegistry.remove(streamId)
}
