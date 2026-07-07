package rpc

import "sync/atomic"

func markStreamOpenAcked(sc *StreamCall) {
	if sc == nil {
		return
	}
	atomic.StoreInt32(&sc.openAcked, 1)
}

func isStreamOpenAcked(sc *StreamCall) bool {
	if sc == nil {
		return false
	}
	return atomic.LoadInt32(&sc.openAcked) != 0
}

func deliverStreamOpenAck(streamId uint64) error {
	sess := globalStreamRegistry.get(streamId)
	if sess == nil || sess.callerStream == nil {
		return ErrStreamNotFound
	}
	markStreamOpenAcked(sess.callerStream)
	if sess.callerStream.client != nil {
		sess.callerStream.client.TouchPendingStream(streamId)
	}
	return nil
}

func writeStreamOpenAck(processor IRpcProcessor, compressLen int, streamId uint64, writer streamWriter) error {
	if writer == nil {
		return deliverStreamOpenAck(streamId)
	}
	return writer(processor, streamId, FrameStreamOpen, 0, false, nil, NilError)
}
