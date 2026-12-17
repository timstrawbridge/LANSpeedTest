package nettest

import (
	"encoding/binary"
	"math"
	"time"
)

const (
	ProtoVersion  = 1
	UDPHeaderSize = 24
)

type ControlMsg struct {
	Type            string  `json:"type"`
	Proto           int     `json:"proto,omitempty"`
	SessionID       string  `json:"session_id,omitempty"`
	SessionTag      uint64  `json:"session_tag,omitempty"`
	Mode            string  `json:"mode,omitempty"` // "tcp_up", "tcp_down", "udp_up"
	Streams         int     `json:"streams,omitempty"`
	DurationMs      int     `json:"duration_ms,omitempty"`
	ChunkKB         int     `json:"chunk_kb,omitempty"`
	DataPort        int     `json:"data_port,omitempty"`
	Bytes           uint64  `json:"bytes,omitempty"`
	PacketsReceived uint64  `json:"packets_received,omitempty"`
	PacketsLost     uint64  `json:"packets_lost,omitempty"`
	LossPercent     float64 `json:"loss_percent,omitempty"`
	JitterUs        float64 `json:"jitter_us,omitempty"`
	ElapsedMs       int64   `json:"elapsed_ms,omitempty"`
	Error           string  `json:"error,omitempty"`
}

type UDPPacketHeader struct {
	SessionTag   uint64
	SeqNum       uint64
	SendUnixNano int64
}

func EncodeUDPHeader(b []byte, hdr UDPPacketHeader) bool {
	if len(b) < UDPHeaderSize {
		return false
	}
	binary.BigEndian.PutUint64(b[0:8], hdr.SessionTag)
	binary.BigEndian.PutUint64(b[8:16], hdr.SeqNum)
	binary.BigEndian.PutUint64(b[16:24], uint64(hdr.SendUnixNano))
	return true
}

func DecodeUDPHeader(b []byte) (UDPPacketHeader, bool) {
	if len(b) < UDPHeaderSize {
		return UDPPacketHeader{}, false
	}
	return UDPPacketHeader{
		SessionTag:   binary.BigEndian.Uint64(b[0:8]),
		SeqNum:       binary.BigEndian.Uint64(b[8:16]),
		SendUnixNano: int64(binary.BigEndian.Uint64(b[16:24])),
	}, true
}

type JitterTracker struct {
	hasPrev     bool
	prevTransit float64 // microseconds
	jitterUs    float64 // microseconds
}

func (j *JitterTracker) Observe(sendUnixNano, recvUnixNano int64) {
	if sendUnixNano <= 0 {
		return
	}
	transitUs := float64(recvUnixNano-sendUnixNano) / 1000.0
	if j.hasPrev {
		diffUs := math.Abs(transitUs - j.prevTransit)
		j.jitterUs += (diffUs - j.jitterUs) / 16.0
	} else {
		j.hasPrev = true
	}
	j.prevTransit = transitUs
}

func (j *JitterTracker) ValueUs() float64 {
	return j.jitterUs
}

func CalcMbps(bytes uint64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return (float64(bytes) * 8.0) / elapsed.Seconds() / 1_000_000.0
}
