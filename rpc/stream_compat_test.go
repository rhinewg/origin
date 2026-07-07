package rpc

import (
	"bytes"
	"testing"
)

func TestMarshalStreamErrorPacket(t *testing.T) {
	var written []byte
	writePacket := func(packet []byte) error {
		written = append(written, packet...)
		return nil
	}
	writeStreamErrorPacket(&JsonProcessor{}, 0, 42, ConvertError(ErrStreamUnsupported), writePacket)
	if len(written) == 0 {
		t.Fatal("expected stream error packet")
	}
	if !bytes.Contains(written, []byte("FRAME_STREAM_ERROR")) && written[0]&0x7f != uint8(RpcProcessorJson) {
		t.Fatalf("unexpected packet head: %v", written[:min(4, len(written))])
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
