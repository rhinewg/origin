package rpc

import (
	"github.com/duanhf2012/origin/v2/util/sync"
	jsoniter "github.com/json-iterator/go"
	"reflect"
)

var json = jsoniter.ConfigCompatibleWithStandardLibrary

type JsonProcessor struct {
}

type JsonRpcRequestData struct {
	Seq           uint64
	rpcMethodId   uint32
	ServiceMethod string
	NoReply       bool
	InParam       []byte
	FrameType     RpcFrameType
	StreamId      uint64
}

type JsonRpcResponseData struct {
	Seq        uint64
	Err        string
	Reply      []byte
	FrameType  RpcFrameType
	StreamId   uint64
	ChunkIndex uint32
	Final      bool
}

var rpcJsonResponseDataPool = sync.NewPool(make(chan interface{}, 10240), func() interface{} {
	return &JsonRpcResponseData{}
})

var rpcJsonRequestDataPool = sync.NewPool(make(chan interface{}, 10240), func() interface{} {
	return &JsonRpcRequestData{}
})

func (jsonProcessor *JsonProcessor) Marshal(v interface{}) ([]byte, error) {
	return json.Marshal(v)
}

func (jsonProcessor *JsonProcessor) Unmarshal(data []byte, v interface{}) error {
	return json.Unmarshal(data, v)
}

func (jsonProcessor *JsonProcessor) MakeRpcRequest(seq uint64, rpcMethodId uint32, serviceMethod string, noReply bool, inParam []byte) IRpcRequestData {
	jsonRpcRequestData := rpcJsonRequestDataPool.Get().(*JsonRpcRequestData)
	jsonRpcRequestData.Seq = seq
	jsonRpcRequestData.rpcMethodId = rpcMethodId
	jsonRpcRequestData.ServiceMethod = serviceMethod
	jsonRpcRequestData.NoReply = noReply
	jsonRpcRequestData.InParam = inParam
	jsonRpcRequestData.FrameType = FrameUnaryRequest
	jsonRpcRequestData.StreamId = 0
	return jsonRpcRequestData
}

func (jsonProcessor *JsonProcessor) MakeStreamRequest(seq uint64, serviceMethod string, streamId uint64, frameType RpcFrameType, inParam []byte) IRpcRequestData {
	jsonRpcRequestData := rpcJsonRequestDataPool.Get().(*JsonRpcRequestData)
	jsonRpcRequestData.Seq = seq
	jsonRpcRequestData.rpcMethodId = 0
	jsonRpcRequestData.ServiceMethod = serviceMethod
	jsonRpcRequestData.NoReply = true
	jsonRpcRequestData.InParam = inParam
	jsonRpcRequestData.FrameType = frameType
	jsonRpcRequestData.StreamId = streamId
	return jsonRpcRequestData
}

func (jsonProcessor *JsonProcessor) MakeRpcResponse(seq uint64, err RpcError, reply []byte) IRpcResponseData {
	jsonRpcResponseData := rpcJsonResponseDataPool.Get().(*JsonRpcResponseData)
	jsonRpcResponseData.Seq = seq
	jsonRpcResponseData.Err = err.Error()
	jsonRpcResponseData.Reply = reply
	jsonRpcResponseData.FrameType = FrameUnaryResponse
	jsonRpcResponseData.StreamId = 0
	jsonRpcResponseData.ChunkIndex = 0
	jsonRpcResponseData.Final = false
	return jsonRpcResponseData
}

func (jsonProcessor *JsonProcessor) MakeStreamResponse(streamId uint64, frameType RpcFrameType, chunkIndex uint32, final bool, err RpcError, reply []byte) IRpcResponseData {
	jsonRpcResponseData := rpcJsonResponseDataPool.Get().(*JsonRpcResponseData)
	jsonRpcResponseData.Seq = 0
	jsonRpcResponseData.Err = err.Error()
	jsonRpcResponseData.Reply = reply
	jsonRpcResponseData.FrameType = frameType
	jsonRpcResponseData.StreamId = streamId
	jsonRpcResponseData.ChunkIndex = chunkIndex
	jsonRpcResponseData.Final = final
	return jsonRpcResponseData
}

func (jsonProcessor *JsonProcessor) ReleaseRpcRequest(rpcRequestData IRpcRequestData) {
	rpcJsonRequestDataPool.Put(rpcRequestData)
}

func (jsonProcessor *JsonProcessor) ReleaseRpcResponse(rpcResponseData IRpcResponseData) {
	rpcJsonResponseDataPool.Put(rpcResponseData)
}

func (jsonProcessor *JsonProcessor) IsParse(param interface{}) bool {
	_, err := json.Marshal(param)
	return err == nil
}

func (jsonProcessor *JsonProcessor) GetProcessorType() RpcProcessorType {
	return RpcProcessorJson
}

func (jsonRpcRequestData *JsonRpcRequestData) IsNoReply() bool {
	return jsonRpcRequestData.NoReply
}

func (jsonRpcRequestData *JsonRpcRequestData) GetSeq() uint64 {
	return jsonRpcRequestData.Seq
}

func (jsonRpcRequestData *JsonRpcRequestData) GetRpcMethodId() uint32 {
	return jsonRpcRequestData.rpcMethodId
}

func (jsonRpcRequestData *JsonRpcRequestData) GetServiceMethod() string {
	return jsonRpcRequestData.ServiceMethod
}

func (jsonRpcRequestData *JsonRpcRequestData) GetInParam() []byte {
	return jsonRpcRequestData.InParam
}

func (jsonRpcRequestData *JsonRpcRequestData) GetFrameType() RpcFrameType {
	return jsonRpcRequestData.FrameType
}

func (jsonRpcRequestData *JsonRpcRequestData) GetStreamId() uint64 {
	return jsonRpcRequestData.StreamId
}

func (jsonRpcResponseData *JsonRpcResponseData) GetSeq() uint64 {
	return jsonRpcResponseData.Seq
}

func (jsonRpcResponseData *JsonRpcResponseData) GetErr() *RpcError {
	if jsonRpcResponseData.Err == "" {
		return nil
	}
	err := RpcError(jsonRpcResponseData.Err)
	return &err
}

func (jsonRpcResponseData *JsonRpcResponseData) GetReply() []byte {
	return jsonRpcResponseData.Reply
}

func (jsonRpcResponseData *JsonRpcResponseData) GetFrameType() RpcFrameType {
	return jsonRpcResponseData.FrameType
}

func (jsonRpcResponseData *JsonRpcResponseData) GetStreamId() uint64 {
	return jsonRpcResponseData.StreamId
}

func (jsonRpcResponseData *JsonRpcResponseData) GetChunkIndex() uint32 {
	return jsonRpcResponseData.ChunkIndex
}

func (jsonRpcResponseData *JsonRpcResponseData) GetFinal() bool {
	return jsonRpcResponseData.Final
}

func (jsonProcessor *JsonProcessor) Clone(src interface{}) (interface{}, error) {
	dstValue := reflect.New(reflect.ValueOf(src).Type().Elem())
	bytes, err := json.Marshal(src)
	if err != nil {
		return nil, err
	}

	dst := dstValue.Interface()
	err = json.Unmarshal(bytes, dst)
	if err != nil {
		return nil, err
	}

	return dst, nil
}
