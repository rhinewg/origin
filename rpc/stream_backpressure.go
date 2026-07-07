package rpc

// IStreamFrameTryPusher is implemented by Service for non-blocking stream frame delivery.
type IStreamFrameTryPusher interface {
	TryPushStreamFrame(frame *StreamFrame) error
}

func isStreamChunkFrame(frame *StreamFrame) bool {
	return frame != nil && !frame.Final && frame.Err == nil && frame.Chunk != nil
}

func pushStreamFrame(handler IRpcHandler, sc *StreamCall, frame *StreamFrame) error {
	if handler == nil {
		return ErrStreamNotFound
	}
	if isStreamChunkFrame(frame) {
		if err := sc.acquireOutboundSlot(); err != nil {
			return err
		}
		if err := tryPushStreamFrame(handler, frame); err != nil {
			sc.releaseOutboundSlot()
			return err
		}
		return nil
	}
	return handler.PushStreamFrame(frame)
}

func tryPushStreamFrame(handler IRpcHandler, frame *StreamFrame) error {
	if handler == nil {
		return ErrStreamNotFound
	}
	if pusher, ok := handler.(IStreamFrameTryPusher); ok {
		return pusher.TryPushStreamFrame(frame)
	}
	if rh, ok := handler.(*RpcHandler); ok && rh.IRpcHandlerChannel != nil {
		if pusher, ok := rh.IRpcHandlerChannel.(IStreamFrameTryPusher); ok {
			return pusher.TryPushStreamFrame(frame)
		}
		return rh.IRpcHandlerChannel.PushStreamFrame(frame)
	}
	return handler.PushStreamFrame(frame)
}
