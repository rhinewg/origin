package rpc

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

	"github.com/duanhf2012/origin/v2/log"
)

func realClientWriter(w IRealClient) IWriter {
	if w == nil {
		return nil
	}
	writer, _ := w.(IWriter)
	return writer
}

func (client *Client) newStreamCall(timeout time.Duration, rpcHandler IRpcHandler, serviceMethod string) *StreamCall {
	sc := MakeStreamCall()
	sc.StreamId = generateStreamID()
	sc.ServiceMethod = serviceMethod
	sc.TimeOut = defaultStreamTimeout(timeout)
	sc.client = client
	sc.rpcHandler = rpcHandler
	client.AddPendingStream(sc)
	globalStreamRegistry.registerCaller(sc.StreamId, sc, rpcHandler)
	return sc
}

func abortStreamCall(client *Client, sc *StreamCall, err error) {
	if sc == nil {
		return
	}
	if sc.resultCh != nil {
		select {
		case sc.resultCh <- StreamResult{Err: err}:
		default:
		}
		close(sc.resultCh)
		sc.resultCh = nil
	}
	client.RemovePendingStream(sc.StreamId)
	globalStreamRegistry.remove(sc.StreamId)
	ReleaseStreamCall(sc)
}

func (client *Client) beginStream(nodeId string, rpcHandler IRpcHandler, serviceMethod string, args interface{}, sc *StreamCall) (CancelStream, error) {
	findIndex := strings.Index(serviceMethod, ".")
	if findIndex == -1 {
		err := errors.New("call serviceMethod " + serviceMethod + " is error")
		if sc.callback != nil && sc.callback.IsValid() {
			sc.callback.Call([]reflect.Value{reflect.New(sc.callback.Type().In(0).Elem()), reflect.ValueOf(err)})
		}
		abortStreamCall(client, sc, err)
		return emptyCancelStream, err
	}

	serviceName := serviceMethod[:findIndex]
	pLocalRpcServer := rpcHandler.GetRpcServer()()
	if _, ok := client.IRealClient.(*LClient); ok {
		return pLocalRpcServer.selfNodeRpcHandlerStreamOpen(client, rpcHandler, serviceName, serviceMethod, args, sc)
	}
	return client.streamOpenRemote(nodeId, rpcHandler, serviceName, serviceMethod, args, sc)
}

func (client *Client) streamOpenRemote(nodeId string, rpcHandler IRpcHandler, serviceName, serviceMethod string, args interface{}, sc *StreamCall) (CancelStream, error) {
	_, processor := GetProcessorType(args)
	inParam, err := processor.Marshal(args)
	if err != nil {
		abortStreamCall(client, sc, err)
		return emptyCancelStream, err
	}

	seq := client.generateSeq()
	rpcReq := processor.MakeStreamRequest(seq, serviceMethod, sc.StreamId, RpcFrameType_FRAME_STREAM_OPEN, inParam)
	bytes, err := processor.Marshal(rpcReq)
	processor.ReleaseRpcRequest(rpcReq)
	if err != nil {
		abortStreamCall(client, sc, err)
		return emptyCancelStream, err
	}

	w := realClientWriter(client.IRealClient)
	if w == nil || !w.IsConnected() {
		err := errors.New("rpc client disconnect, call " + serviceMethod)
		abortStreamCall(client, sc, err)
		return emptyCancelStream, err
	}

	bCompress, payload, compressBuff := compressPayload(client.compressBytesLen, bytes, processor.GetProcessorType())
	err = w.WriteMsg(nodeId, []byte{uint8(processor.GetProcessorType()) | bCompress}, payload)
	releaseCompressBuff(compressBuff)
	if err != nil {
		abortStreamCall(client, sc, err)
		return emptyCancelStream, err
	}

	streamId := sc.StreamId
	cancel := CancelStream(func() {
		client.sendStreamCancel(nodeId, processor, streamId)
		cancelStreamSession(streamId, client, context.Canceled)
	})
	return cancel, nil
}

func (client *Client) isLocalClient() bool {
	_, ok := client.IRealClient.(*LClient)
	return ok
}

func (client *Client) sendStreamAck(streamId uint64) {
	if streamId == 0 || client.isLocalClient() {
		return
	}
	nodeId := client.GetTargetNodeId()
	processor := &JsonProcessor{}
	rpcReq := processor.MakeStreamRequest(0, "", streamId, RpcFrameType_FRAME_STREAM_ACK, nil)
	bytes, err := processor.Marshal(rpcReq)
	processor.ReleaseRpcRequest(rpcReq)
	if err != nil {
		return
	}
	w := realClientWriter(client.IRealClient)
	if w == nil || !w.IsConnected() {
		return
	}
	bCompress, payload, compressBuff := compressPayload(client.compressBytesLen, bytes, processor.GetProcessorType())
	_ = w.WriteMsg(nodeId, []byte{uint8(processor.GetProcessorType()) | bCompress}, payload)
	releaseCompressBuff(compressBuff)
}

func (client *Client) sendStreamCancel(nodeId string, processor IRpcProcessor, streamId uint64) {
	rpcReq := processor.MakeStreamRequest(0, "", streamId, RpcFrameType_FRAME_STREAM_CANCEL, nil)
	bytes, err := processor.Marshal(rpcReq)
	processor.ReleaseRpcRequest(rpcReq)
	if err != nil {
		return
	}
	w := realClientWriter(client.IRealClient)
	if w == nil || !w.IsConnected() {
		return
	}
	bCompress, payload, compressBuff := compressPayload(client.compressBytesLen, bytes, processor.GetProcessorType())
	_ = w.WriteMsg(nodeId, []byte{uint8(processor.GetProcessorType()) | bCompress}, payload)
	releaseCompressBuff(compressBuff)
}

func compressPayload(compressBytesLen int, bytes []byte, processorType RpcProcessorType) (bCompress uint8, out []byte, compressBuff []byte) {
	out = bytes
	if compressBytesLen > 0 && len(bytes) >= compressBytesLen {
		var cErr error
		compressBuff, cErr = compressor.CompressBlock(bytes)
		if cErr == nil && len(compressBuff) < len(bytes) {
			out = compressBuff
			bCompress = 1 << 7
		}
	}
	return bCompress, out, compressBuff
}

func releaseCompressBuff(compressBuff []byte) {
	if cap(compressBuff) > 0 {
		compressor.CompressBufferCollection(compressBuff)
	}
}

func (client *Client) processRpcResponse(responseData []byte) error {
	bCompress := (responseData[0] >> 7) > 0
	processor := GetProcessor(responseData[0] & 0x7f)
	if processor == nil {
		err := errors.New("cannot find processor")
		log.Error(err.Error())
		return err
	}

	byteData := responseData[1:]
	var compressBuff []byte
	if bCompress {
		var unCompressErr error
		compressBuff, unCompressErr = compressor.UncompressBlock(byteData)
		if unCompressErr != nil {
			return errors.New("uncompressBlock failed")
		}
		byteData = compressBuff
	}

	response := RpcResponse{}
	response.RpcResponseData = processor.MakeRpcResponse(0, "", nil)
	err := processor.Unmarshal(byteData, response.RpcResponseData)
	if cap(compressBuff) > 0 {
		compressor.UnCompressBufferCollection(compressBuff)
	}
	if err != nil {
		processor.ReleaseRpcResponse(response.RpcResponseData)
		log.Error("rpcClient Unmarshal head error", log.ErrorField("error", err))
		return nil
	}

	if isStreamResponseFrame(response.RpcResponseData.GetFrameType()) {
		err = client.processStreamResponse(processor, &response)
		processor.ReleaseRpcResponse(response.RpcResponseData)
		return err
	}

	err = client.processUnaryResponse(processor, &response)
	processor.ReleaseRpcResponse(response.RpcResponseData)
	return err
}

func (client *Client) processUnaryResponse(processor IRpcProcessor, response *RpcResponse) error {
	v := client.RemovePending(response.RpcResponseData.GetSeq())
	if v == nil {
		log.Error("rpcClient cannot find seq", log.Uint64("seq", response.RpcResponseData.GetSeq()))
		return nil
	}
	v.Err = nil
	if len(response.RpcResponseData.GetReply()) > 0 {
		err := processor.Unmarshal(response.RpcResponseData.GetReply(), v.Reply)
		if err != nil {
			v.Err = err
		}
	}
	if response.RpcResponseData.GetErr() != nil {
		v.Err = response.RpcResponseData.GetErr()
	}
	if v.callback != nil && v.callback.IsValid() {
		v.rpcHandler.PushRpcResponse(v)
	} else {
		v.done <- v
	}
	return nil
}

func (client *Client) processStreamResponse(processor IRpcProcessor, response *RpcResponse) error {
	streamId := response.RpcResponseData.GetStreamId()
	sc := client.FindPendingStream(streamId)
	if sc == nil {
		log.Error("rpcClient cannot find stream", log.Uint64("streamId", streamId))
		return nil
	}

	frameType := response.RpcResponseData.GetFrameType()
	final := response.RpcResponseData.GetFinal()
	var rpcErr error
	if response.RpcResponseData.GetErr() != nil {
		rpcErr = response.RpcResponseData.GetErr()
	}

	if frameType == RpcFrameType_FRAME_STREAM_OPEN && !final && rpcErr == nil {
		markStreamOpenAcked(sc)
		client.TouchPendingStream(streamId)
		return nil
	}

	chunkIndex := response.RpcResponseData.GetChunkIndex()
	if frameType == RpcFrameType_FRAME_STREAM_CHUNK && chunkIndex > 0 {
		if !isStreamOpenAcked(sc) {
			rpcErr = ErrStreamUnsupported
			final = true
		} else if chunkIndex <= sc.lastChunkIndex {
			rpcErr = ErrStreamOutOfOrder
			final = true
		} else {
			sc.lastChunkIndex = chunkIndex
		}
	}

	var chunk interface{}
	if len(response.RpcResponseData.GetReply()) > 0 && sc.chunkType != nil {
		chunk = reflect.New(sc.chunkType.Elem()).Interface()
		if err := processor.Unmarshal(response.RpcResponseData.GetReply(), chunk); err != nil {
			rpcErr = err
			final = true
		}
	}

	if !final && rpcErr == nil && frameType == RpcFrameType_FRAME_STREAM_CHUNK {
		client.TouchPendingStream(streamId)
	}

	frame := &StreamFrame{
		StreamCall: sc,
		Chunk:      chunk,
		Err:        rpcErr,
		Final:      final || frameType == RpcFrameType_FRAME_STREAM_CLOSE || frameType == RpcFrameType_FRAME_STREAM_ERROR,
	}
	err := pushStreamFrame(sc.rpcHandler, sc, frame)
	if errors.Is(err, ErrStreamBackpressure) {
		cancelStreamSession(streamId, client, ErrStreamBackpressure)
	}
	return err
}
