package rpc

type IRpcProcessor interface {
	Clone(src interface{}) (interface{}, error)
	Marshal(v interface{}) ([]byte, error)
	Unmarshal(data []byte, v interface{}) error
	MakeRpcRequest(seq uint64, rpcMethodId uint32, serviceMethod string, noReply bool, inParam []byte) IRpcRequestData
	MakeRpcResponse(seq uint64, err RpcError, reply []byte) IRpcResponseData
	MakeStreamResponse(streamId uint64, frameType RpcFrameType, chunkIndex uint32, final bool, err RpcError, reply []byte) IRpcResponseData
	MakeStreamRequest(seq uint64, serviceMethod string, streamId uint64, frameType RpcFrameType, inParam []byte) IRpcRequestData

	ReleaseRpcRequest(rpcRequestData IRpcRequestData)
	ReleaseRpcResponse(rpcResponseData IRpcResponseData)
	IsParse(param interface{}) bool
	GetProcessorType() RpcProcessorType
}
