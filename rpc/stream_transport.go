package rpc

import (
	"github.com/duanhf2012/origin/v2/log"
)

func isStreamResponseFrame(frameType RpcFrameType) bool {
	return frameType >= RpcFrameType_FRAME_STREAM_OPEN
}

func marshalStreamResponsePacket(processor IRpcProcessor, compressBytesLen int, streamId uint64, frameType RpcFrameType, chunkIndex uint32, final bool, payload []byte, rpcError RpcError) []byte {
	respData := processor.MakeStreamResponse(streamId, frameType, chunkIndex, final, rpcError, payload)
	var rpcResponse RpcResponse
	rpcResponse.RpcResponseData = respData
	bytes, errM := processor.Marshal(rpcResponse.RpcResponseData)
	processor.ReleaseRpcResponse(rpcResponse.RpcResponseData)
	if errM != nil {
		log.Error("marshal stream RpcResponseData failed", log.Uint64("streamId", streamId), log.ErrorField("error", errM))
		return nil
	}

	bCompress := uint8(0)
	sendBytes := bytes
	var compressBuff []byte
	if compressBytesLen > 0 && len(bytes) >= compressBytesLen {
		var cErr error
		compressBuff, cErr = compressor.CompressBlock(bytes)
		if cErr == nil && len(compressBuff) < len(bytes) {
			sendBytes = compressBuff
			bCompress = 1 << 7
		}
	}
	out := append([]byte{uint8(processor.GetProcessorType()) | bCompress}, sendBytes...)
	if cap(compressBuff) > 0 {
		compressor.CompressBufferCollection(compressBuff)
	}
	return out
}
