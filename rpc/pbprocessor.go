package rpc

import (
	"fmt"

	"github.com/duanhf2012/origin/v2/util/sync"
	"google.golang.org/protobuf/proto"
)

type PBProcessor struct {
}

var rpcPbResponseDataPool = sync.NewPool(make(chan interface{}, 10240), func() interface{} {
	return &PBRpcResponseData{}
})

var rpcPbRequestDataPool = sync.NewPool(make(chan interface{}, 10240), func() interface{} {
	return &PBRpcRequestData{}
})

func (slf *PBRpcRequestData) resetRequest(seq uint64, rpcMethodId uint32, serviceMethod string, noReply bool, inParam []byte, frameType RpcFrameType, streamId uint64) {
	slf.Seq = seq
	slf.RpcMethodId = rpcMethodId
	slf.ServiceMethod = serviceMethod
	slf.NoReply = noReply
	slf.InParam = inParam
	slf.FrameType = frameType
	slf.StreamId = streamId
}

func (slf *PBRpcRequestData) MakeRequest(seq uint64, rpcMethodId uint32, serviceMethod string, noReply bool, inParam []byte) *PBRpcRequestData {
	slf.resetRequest(seq, rpcMethodId, serviceMethod, noReply, inParam, RpcFrameType_FRAME_UNARY_REQUEST, 0)
	return slf
}

func (slf *PBRpcResponseData) resetResponse(seq, streamId uint64, frameType RpcFrameType, chunkIndex uint32, final bool, err RpcError, reply []byte) {
	slf.Seq = seq
	slf.Error = err.Error()
	slf.Reply = reply
	slf.FrameType = frameType
	slf.StreamId = streamId
	slf.ChunkIndex = chunkIndex
	slf.Final = final
}

func (slf *PBRpcResponseData) MakeResponse(seq uint64, err RpcError, reply []byte) *PBRpcResponseData {
	slf.resetResponse(seq, 0, RpcFrameType_FRAME_UNARY_RESPONSE, 0, false, err, reply)
	return slf
}

func (slf *PBProcessor) Marshal(v interface{}) ([]byte, error) {
	return proto.Marshal(v.(proto.Message))
}

func (slf *PBProcessor) Unmarshal(data []byte, msg interface{}) error {
	protoMsg, ok := msg.(proto.Message)
	if !ok {
		return fmt.Errorf("%+v is not of proto.Message type", msg)
	}
	return proto.Unmarshal(data, protoMsg)
}

func (slf *PBProcessor) MakeRpcRequest(seq uint64, rpcMethodId uint32, serviceMethod string, noReply bool, inParam []byte) IRpcRequestData {
	pbReq := rpcPbRequestDataPool.Get().(*PBRpcRequestData)
	pbReq.MakeRequest(seq, rpcMethodId, serviceMethod, noReply, inParam)
	return pbReq
}

func (slf *PBProcessor) MakeStreamRequest(seq uint64, serviceMethod string, streamId uint64, frameType RpcFrameType, inParam []byte) IRpcRequestData {
	pbReq := rpcPbRequestDataPool.Get().(*PBRpcRequestData)
	pbReq.resetRequest(seq, 0, serviceMethod, true, inParam, frameType, streamId)
	return pbReq
}

func (slf *PBProcessor) MakeRpcResponse(seq uint64, err RpcError, reply []byte) IRpcResponseData {
	pbRes := rpcPbResponseDataPool.Get().(*PBRpcResponseData)
	pbRes.MakeResponse(seq, err, reply)
	return pbRes
}

func (slf *PBProcessor) MakeStreamResponse(streamId uint64, frameType RpcFrameType, chunkIndex uint32, final bool, err RpcError, reply []byte) IRpcResponseData {
	pbRes := rpcPbResponseDataPool.Get().(*PBRpcResponseData)
	pbRes.resetResponse(0, streamId, frameType, chunkIndex, final, err, reply)
	return pbRes
}

func (slf *PBProcessor) ReleaseRpcRequest(rpcRequestData IRpcRequestData) {
	rpcPbRequestDataPool.Put(rpcRequestData)
}

func (slf *PBProcessor) ReleaseRpcResponse(rpcResponseData IRpcResponseData) {
	rpcPbResponseDataPool.Put(rpcResponseData)
}

func (slf *PBProcessor) IsParse(param interface{}) bool {
	_, ok := param.(proto.Message)
	return ok
}

func (slf *PBProcessor) GetProcessorType() RpcProcessorType {
	return RpcProcessorPB
}

func (slf *PBProcessor) Clone(src interface{}) (interface{}, error) {
	srcMsg, ok := src.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("param is not of proto.message type")
	}
	return proto.Clone(srcMsg), nil
}

func (slf *PBRpcRequestData) IsNoReply() bool {
	return slf.GetNoReply()
}

func (slf *PBRpcResponseData) GetErr() *RpcError {
	if slf.GetError() == "" {
		return nil
	}
	err := RpcError(slf.GetError())
	return &err
}
