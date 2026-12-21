package nettest

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type Server struct {
	ListenAddr string
	DataPort   int

	sessionMu sync.Mutex
}

func dataListenAddr(port int) string {
	if port <= 0 {
		return ":0"
	}
	return fmt.Sprintf(":%d", port)
}

func (s *Server) Run(ctx context.Context) error {
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", s.ListenAddr)
	if err != nil {
		return fmt.Errorf("[control listen] %w", err)
	}
	defer ln.Close()

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	var wg sync.WaitGroup
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Temporary() {
				continue
			}
			return fmt.Errorf("[control accept] %w", err)
		}

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			s.handleControl(ctx, c)
		}(conn)
	}

	wg.Wait()
	return nil
}

func (s *Server) handleControl(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	var writeMu sync.Mutex
	send := func(msg ControlMsg) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		raw, err := json.Marshal(msg)
		if err != nil {
			return fmt.Errorf("[control write] %w", err)
		}
		raw = append(raw, '\n')
		if _, err = conn.Write(raw); err != nil {
			return fmt.Errorf("[control write] %w", err)
		}
		return nil
	}

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 4096), 64*1024)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var req ControlMsg
		if err := json.Unmarshal(line, &req); err != nil {
			_ = send(ControlMsg{Type: "error", Error: "[control read] invalid json"})
			continue
		}

		switch req.Type {
		case "hello":
			if req.Proto != ProtoVersion {
				_ = send(ControlMsg{Type: "error", Error: "[control handshake] unsupported protocol version"})
				return
			}
			_ = send(ControlMsg{Type: "welcome", Proto: ProtoVersion})

		case "start":
			s.runSession(ctx, req, send)
		}
	}
}

func (s *Server) runSession(ctx context.Context, req ControlMsg, send func(ControlMsg) error) {
	if !s.sessionMu.TryLock() {
		_ = send(ControlMsg{Type: "error", Error: "[session busy] another test is already running"})
		return
	}
	defer s.sessionMu.Unlock()

	streams := clamp(req.Streams, 1, 64)
	durMs := clamp(req.DurationMs, 100, 300_000)
	chunkKB := clamp(req.ChunkKB, 1, 4096)

	duration := time.Duration(durMs) * time.Millisecond
	chunkSize := chunkKB * 1024

	sessionID, sessionTag, err := newSessionIDs()
	if err != nil {
		_ = send(ControlMsg{Type: "error", Error: "[session init] session id generation failed"})
		return
	}

	switch req.Mode {
	case "tcp_up", "tcp_down":
		s.runTCPSession(ctx, req.Mode, sessionID, streams, duration, chunkSize, send)
	case "udp_up":
		s.runUDPUploadSession(ctx, sessionID, sessionTag, duration, chunkSize, send)
	default:
		_ = send(ControlMsg{Type: "error", SessionID: sessionID, Error: "[session init] unsupported mode"})
	}
}

func (s *Server) runTCPSession(
	ctx context.Context,
	mode string,
	sessionID string,
	streams int,
	duration time.Duration,
	chunkSize int,
	send func(ControlMsg) error,
) {
	lc := net.ListenConfig{}
	dataLn, err := lc.Listen(ctx, "tcp", dataListenAddr(s.DataPort))
	if err != nil {
		_ = send(ControlMsg{Type: "error", SessionID: sessionID, Error: fmt.Sprintf("[data port listen] %v", err)})
		return
	}
	defer dataLn.Close()

	port := dataLn.Addr().(*net.TCPAddr).Port
	if err := send(ControlMsg{
		Type:      "ready",
		SessionID: sessionID,
		DataPort:  port,
	}); err != nil {
		return
	}

	sessCtx, cancel := context.WithTimeout(ctx, duration+10*time.Second)
	defer cancel()

	// Single session-wide accept deadline so slower stream handshakes do not race.
	if tcpLn, ok := dataLn.(*net.TCPListener); ok {
		_ = tcpLn.SetDeadline(time.Now().Add(10 * time.Second))
	}

	go func() {
		<-sessCtx.Done()
		_ = dataLn.Close()
	}()

	var totalBytes atomic.Uint64
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstStageErr string
	recordErr := func(stage string, err error) {
		if err == nil || sessCtx.Err() != nil {
			return
		}
		errMu.Lock()
		if firstStageErr == "" {
			firstStageErr = fmt.Sprintf("[%s] %v", stage, err)
		}
		errMu.Unlock()
	}

	start := time.Now()

	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			c, err := dataLn.Accept()
			if err != nil {
				recordErr("data port accept", err)
				return
			}
			defer c.Close()

			if deadline, ok := sessCtx.Deadline(); ok {
				_ = c.SetDeadline(deadline)
			}

			buf := make([]byte, chunkSize)
			if mode == "tcp_up" {
				for {
					n, err := c.Read(buf)
					if n > 0 {
						totalBytes.Add(uint64(n))
					}
					if err != nil {
						if !errors.Is(err, io.EOF) {
							recordErr("data read", err)
						}
						return
					}
				}
			} else {
				for {
					n, err := c.Write(buf)
					if n > 0 {
						totalBytes.Add(uint64(n))
					}
					if err != nil {
						recordErr("data write", err)
						return
					}
				}
			}
		}()
	}

	wg.Wait()
	elapsed := time.Since(start)

	msg := ControlMsg{
		Type:      "stats",
		SessionID: sessionID,
		Mode:      mode,
		Bytes:     totalBytes.Load(),
		ElapsedMs: elapsed.Milliseconds(),
	}
	if firstStageErr != "" {
		msg.Error = firstStageErr
	}
	_ = send(msg)
}

func (s *Server) runUDPUploadSession(
	ctx context.Context,
	sessionID string,
	sessionTag uint64,
	duration time.Duration,
	chunkSize int,
	send func(ControlMsg) error,
) {
	lc := net.ListenConfig{}
	pc, err := lc.ListenPacket(ctx, "udp", dataListenAddr(s.DataPort))
	if err != nil {
		_ = send(ControlMsg{Type: "error", SessionID: sessionID, Error: fmt.Sprintf("[data port listen] %v", err)})
		return
	}
	defer pc.Close()

	if uc, ok := pc.(*net.UDPConn); ok {
		_ = uc.SetReadBuffer(4 * 1024 * 1024)
	}

	port := pc.LocalAddr().(*net.UDPAddr).Port
	if err := send(ControlMsg{
		Type:       "ready",
		SessionID:  sessionID,
		SessionTag: sessionTag,
		DataPort:   port,
	}); err != nil {
		return
	}

	testCtx, cancel := context.WithTimeout(ctx, duration+2*time.Second)
	defer cancel()

	go func() {
		<-testCtx.Done()
		_ = pc.Close()
	}()

	var (
		bytesRecv  atomic.Uint64
		pktsRecv   uint64
		highestSeq uint64
		seenFirst  bool
		jitter     JitterTracker
	)

	pktSize := max(chunkSize, UDPHeaderSize+16)
	buf := make([]byte, pktSize)
	start := time.Now()

	for {
		if deadline, ok := testCtx.Deadline(); ok {
			_ = pc.SetReadDeadline(deadline)
		}

		n, _, err := pc.ReadFrom(buf)
		recvNano := time.Now().UnixNano()
		if err != nil {
			if testCtx.Err() != nil {
				break
			}
			_ = send(ControlMsg{Type: "error", SessionID: sessionID, Error: fmt.Sprintf("[data read] %v", err)})
			return
		}

		hdr, ok := DecodeUDPHeader(buf[:n])
		if !ok || hdr.SessionTag != sessionTag {
			continue
		}

		pktsRecv++
		bytesRecv.Add(uint64(n))
		if !seenFirst || hdr.SeqNum > highestSeq {
			highestSeq = hdr.SeqNum
			seenFirst = true
		}
		jitter.Observe(hdr.SendUnixNano, recvNano)
	}

	elapsed := time.Since(start)
	var lost uint64
	var lossPct float64
	if seenFirst {
		expected := highestSeq + 1
		if expected > pktsRecv {
			lost = expected - pktsRecv
		}
		if expected > 0 {
			lossPct = (float64(lost) / float64(expected)) * 100.0
		}
	}

	_ = send(ControlMsg{
		Type:            "stats",
		SessionID:       sessionID,
		Mode:            "udp_up",
		Bytes:           bytesRecv.Load(),
		PacketsReceived: pktsRecv,
		PacketsLost:     lost,
		LossPercent:     lossPct,
		JitterUs:        jitter.ValueUs(),
		ElapsedMs:       elapsed.Milliseconds(),
	})
}

func newSessionIDs() (string, uint64, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", 0, err
	}
	tag := binary.BigEndian.Uint64(raw[:])
	return hex.EncodeToString(raw[:4]), tag, nil
}

func clamp(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
