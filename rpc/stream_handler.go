package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"time"

	"github.com/duanhf2012/origin/v2/log"
)

func (handler *RpcHandler) PushStreamFrame(frame *StreamFrame) error {
	if handler.IRpcHandlerChannel == nil {
		return errors.New("rpc handler channel is nil")
	}
	return handler.IRpcHandlerChannel.PushStreamFrame(frame)
}

func (handler *RpcHandler) HandlerRpcStreamFrameCB(frame *StreamFrame) {
	defer func() {
		if r := recover(); r != nil {
			log.StackError(fmt.Sprint(r))
		}
	}()
	if frame == nil || frame.StreamCall == nil {
		return
	}

	sc := frame.StreamCall
	if sc.callback != nil && sc.callback.IsValid() {
		handler.deliverStreamAsync(sc, frame)
	} else if sc.resultCh != nil {
		handler.deliverStreamResult(sc, frame)
	}

	if frame.Final || frame.Err != nil {
		handler.cleanupStreamCall(sc, frame)
	}
}

func (handler *RpcHandler) deliverStreamAsync(sc *StreamCall, frame *StreamFrame) {
	if frame.Final || frame.Err != nil {
		errVal := nilError
		if frame.Err != nil {
			errVal = reflect.ValueOf(frame.Err)
		} else if frame.Final {
			errVal = reflect.ValueOf(io.EOF)
		}
		chunkVal := reflect.Zero(sc.callback.Type().In(0))
		if frame.Chunk != nil {
			chunkVal = reflect.ValueOf(frame.Chunk)
		}
		sc.callback.Call([]reflect.Value{chunkVal, errVal})
		return
	}
	if frame.Chunk != nil {
		sc.callback.Call([]reflect.Value{reflect.ValueOf(frame.Chunk), nilError})
		sc.releaseOutboundSlot()
		if sc.client != nil {
			sc.client.TouchPendingStream(sc.StreamId)
		}
	}
}

func (handler *RpcHandler) deliverStreamResult(sc *StreamCall, frame *StreamFrame) {
	ch := sc.resultCh
	if ch == nil {
		return
	}
	if frame.Final || frame.Err != nil {
		err := frame.Err
		if err == nil {
			err = io.EOF
		}
		ch <- StreamResult{Chunk: frame.Chunk, Err: err}
		close(ch)
		sc.resultCh = nil
		return
	}
	if frame.Chunk != nil {
		select {
		case ch <- StreamResult{Chunk: frame.Chunk}:
			sc.releaseOutboundSlot()
		default:
			ch <- StreamResult{Chunk: frame.Chunk}
			sc.releaseOutboundSlot()
		}
		if sc.client != nil {
			sc.client.TouchPendingStream(sc.StreamId)
		}
	}
}

func (handler *RpcHandler) cleanupStreamCall(sc *StreamCall, frame *StreamFrame) {
	if sc.client != nil {
		sc.client.RemovePendingStream(sc.StreamId)
	}
	globalStreamRegistry.remove(sc.StreamId)
	if frame != nil && frame.Err != nil {
		sc.finish(frame.Err)
	} else {
		sc.finish(nil)
	}
	ReleaseStreamCall(sc)
}

func (handler *RpcHandler) handleStreamRpcOpen(v RpcMethodInfo, request *RpcRequest) {
	streamId := request.streamId
	if streamId == 0 {
		streamId = generateStreamID()
	}

	ctx, cancel := context.WithCancel(context.Background())
	writer := request.streamWriter
	responder := newServerStreamResponder(streamId, ctx, cancel, handler, request.rpcProcessor, request.connTag, writer)
	globalStreamRegistry.attachServer(streamId, cancel, responder)

	if err := writeStreamOpenAck(request.rpcProcessor, 0, streamId, writer); err != nil {
		_ = responder.Close(err)
		return
	}

	paramList := []reflect.Value{
		reflect.ValueOf(handler.GetRpcHandler()),
		reflect.ValueOf(responder),
		reflect.ValueOf(request.inParam),
	}
	returnValues := v.method.Func.Call(paramList)
	if len(returnValues) > 0 {
		if errInter := returnValues[0].Interface(); errInter != nil {
			_ = responder.Close(errInter.(error))
		}
	}
}

func (handler *RpcHandler) AsyncStreamCall(serviceMethod string, args interface{}, callback interface{}) (CancelStream, error) {
	return handler.AsyncStreamCallWithTimeout(time.Duration(DefaultRpcStreamTimeout)*time.Second, serviceMethod, args, callback)
}

func (handler *RpcHandler) AsyncStreamCallWithTimeout(timeout time.Duration, serviceMethod string, args interface{}, callback interface{}) (CancelStream, error) {
	return handler.asyncStreamCallRpc(timeout, NodeIdNull, serviceMethod, args, callback)
}

func (handler *RpcHandler) AsyncStreamCallNode(nodeId string, serviceMethod string, args interface{}, callback interface{}) (CancelStream, error) {
	return handler.asyncStreamCallRpc(DefaultRpcTimeout, nodeId, serviceMethod, args, callback)
}

func (handler *RpcHandler) StreamCall(ctx context.Context, serviceMethod string, args interface{}, chunkPtr interface{}) (<-chan StreamResult, error) {
	ch, cancel, err := handler.StreamCallWithTimeout(streamTimeoutFromCtx(ctx), serviceMethod, args, chunkPtr)
	if err != nil {
		return nil, err
	}
	if ctx != nil {
		go func() {
			select {
			case <-ctx.Done():
				cancel()
			case <-ch:
			}
		}()
	}
	return ch, nil
}

func (handler *RpcHandler) StreamCallWithTimeout(timeout time.Duration, serviceMethod string, args interface{}, chunkPtr interface{}) (<-chan StreamResult, CancelStream, error) {
	return handler.streamCallRpc(timeout, NodeIdNull, serviceMethod, args, chunkPtr)
}

func (handler *RpcHandler) StreamCallNode(ctx context.Context, nodeId string, serviceMethod string, args interface{}, chunkPtr interface{}) (<-chan StreamResult, error) {
	timeout := streamTimeoutFromCtx(ctx)
	if timeout == 0 {
		return nil, context.DeadlineExceeded
	}
	ch, cancel, err := handler.streamCallRpc(timeout, nodeId, serviceMethod, args, chunkPtr)
	if err != nil {
		return nil, err
	}
	if ctx != nil {
		go func() {
			select {
			case <-ctx.Done():
				cancel()
			case <-ch:
			}
		}()
	}
	return ch, nil
}

func (handler *RpcHandler) asyncStreamCallRpc(timeout time.Duration, nodeId string, serviceMethod string, args interface{}, callback interface{}) (CancelStream, error) {
	fVal := reflect.ValueOf(callback)
	if fVal.Kind() != reflect.Func {
		err := errors.New("call " + serviceMethod + " input callback param is error")
		log.Error("stream callback param is error", log.String("serviceMethod", serviceMethod))
		return emptyCancelStream, err
	}
	if fVal.Type().NumIn() != 2 {
		err := errors.New("call " + serviceMethod + " callback param function is error")
		return emptyCancelStream, err
	}
	if fVal.Type().In(0).Kind() != reflect.Ptr || fVal.Type().In(1).String() != "error" {
		err := errors.New("call " + serviceMethod + " callback param function is error")
		return emptyCancelStream, err
	}

	timeout = defaultStreamTimeout(timeout)
	pClientList := make([]*Client, 0, 1)
	err, pClientList := handler.funcRpcClient(nodeId, serviceMethod, false, pClientList[:])
	if len(pClientList) == 0 || err != nil {
		if err == nil {
			if nodeId != NodeIdNull {
				err = fmt.Errorf("cannot find %s from nodeId %s", serviceMethod, nodeId)
			} else {
				err = fmt.Errorf("no %s service found in the origin network", serviceMethod)
			}
		}
		chunk := reflect.New(fVal.Type().In(0).Elem()).Interface()
		fVal.Call([]reflect.Value{reflect.ValueOf(chunk), reflect.ValueOf(err)})
		return emptyCancelStream, nil
	}
	if len(pClientList) > 1 {
		err := errors.New("cannot call more then 1 node")
		chunk := reflect.New(fVal.Type().In(0).Elem()).Interface()
		fVal.Call([]reflect.Value{reflect.ValueOf(chunk), reflect.ValueOf(err)})
		return emptyCancelStream, nil
	}

	sc := pClientList[0].newStreamCall(timeout, handler, serviceMethod)
	sc.callback = &fVal
	sc.chunkType = fVal.Type().In(0)
	return pClientList[0].beginStream(pClientList[0].GetTargetNodeId(), handler, serviceMethod, args, sc)
}

func (handler *RpcHandler) streamCallRpc(timeout time.Duration, nodeId string, serviceMethod string, args interface{}, chunkPtr interface{}) (<-chan StreamResult, CancelStream, error) {
	chunkType := reflect.TypeOf(chunkPtr)
	if chunkType == nil || chunkType.Kind() != reflect.Ptr {
		err := errors.New("call " + serviceMethod + " chunkPtr must be a pointer type")
		return nil, emptyCancelStream, err
	}

	timeout = defaultStreamTimeout(timeout)
	pClientList := make([]*Client, 0, 1)
	err, pClientList := handler.funcRpcClient(nodeId, serviceMethod, false, pClientList[:])
	if len(pClientList) == 0 || err != nil {
		if err == nil {
			if nodeId != NodeIdNull {
				err = fmt.Errorf("cannot find %s from nodeId %s", serviceMethod, nodeId)
			} else {
				err = fmt.Errorf("no %s service found in the origin network", serviceMethod)
			}
		}
		return nil, emptyCancelStream, err
	}
	if len(pClientList) > 1 {
		return nil, emptyCancelStream, errors.New("cannot call more then 1 node")
	}

	client := pClientList[0]
	sc := client.newStreamCall(timeout, handler, serviceMethod)
	sc.chunkType = chunkType
	sc.resultCh = make(chan StreamResult, DefaultStreamResultBuffer)

	cancel, err := client.beginStream(client.GetTargetNodeId(), handler, serviceMethod, args, sc)
	if err != nil {
		return nil, emptyCancelStream, err
	}
	return sc.resultCh, cancel, nil
}
