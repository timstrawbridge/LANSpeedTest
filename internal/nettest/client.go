package nettest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type ClientConfig struct {
	ServerAddr string // host:port, e.g. "192.168.1.50:5201"
	Mode       string // "tcp_up", "tcp_down", "udp_up"
	Streams    int
	Duration   time.Duration
	ChunkKB    int
}

type ClientSummary struct {
	Mode            string  `json:"mode"`
	ClientBytes     uint64  `json:"client_bytes"`
	ServerBytes     uint64  `json:"server_bytes"`
	ClientMbps      float64 `json:"client_mbps"`
	ServerMbps      float64 `json:"server_mbps"`
	PacketsReceived uint64  `json:"packets_received,omitempty"`
	PacketsLost     uint64  `json:"packets_lost,omitempty"`
	LossPercent     float64 `json:"loss_percent,omitempty"`
	JitterUs        float64 `json:"jitter_us,omitempty"`
	ElapsedMs       int64   `json:"elapsed_ms"`
}

func RunClient(ctx context.Context, cfg ClientConfig) (ClientSummary, error) {
	var d net.Dialer
	ctrlConn, err := d.DialContext(ctx, "tcp", cfg.ServerAddr)
	if err != nil {
		return ClientSummary{}, fmt.Errorf("connect control: %w", err)
	}
	defer ctrlConn.Close()

	send := func(msg ControlMsg) error {
		_ = ctrlConn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		b, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		_, err = ctrlConn.Write(b)
		return err
	}

	scanner := bufio.NewScanner(ctrlConn)
	scanner.Buffer(make([]byte, 4096), 64*1024)

	if err := send(ControlMsg{Type: "hello", Proto: ProtoVersion}); err != nil {
		return ClientSummary{}, fmt.Errorf("send hello: %w", err)
	}
	if !scanner.Scan() {
		return ClientSummary{}, errors.New("no welcome from server")
	}
	var welcome ControlMsg
	if err := json.Unmarshal(scanner.Bytes(), &welcome); err != nil {
		return ClientSummary{}, fmt.Errorf("decode welcome: %w", err)
	}
	if welcome.Type == "error" {
		return ClientSummary{}, errors.New(welcome.Error)
	}

	streams := clamp(cfg.Streams, 1, 64)
	chunkKB := clamp(cfg.ChunkKB, 1, 4096)
	durMs := max(int(cfg.Duration.Milliseconds()), 100)

	if err := send(ControlMsg{
		Type:       "start",
		Mode:       cfg.Mode,
		Streams:    streams,
		DurationMs: durMs,
		ChunkKB:    chunkKB,
	}); err != nil {
		return ClientSummary{}, fmt.Errorf("send start: %w", err)
	}

	if !scanner.Scan() {
		return ClientSummary{}, errors.New("no ready response from server")
	}
	var ready ControlMsg
	if err := json.Unmarshal(scanner.Bytes(), &ready); err != nil {
		return ClientSummary{}, fmt.Errorf("decode ready: %w", err)
	}
	if ready.Type == "error" {
		return ClientSummary{}, errors.New(ready.Error)
	}

	host, _, err := net.SplitHostPort(cfg.ServerAddr)
	if err != nil {
		return ClientSummary{}, fmt.Errorf("parse server addr: %w", err)
	}
	dataAddr := net.JoinHostPort(host, strconv.Itoa(ready.DataPort))

	var (
		clientBytes uint64
		elapsed     time.Duration
	)
	switch cfg.Mode {
	case "tcp_up":
		clientBytes, elapsed, err = runTCPClientUpload(ctx, dataAddr, streams, time.Duration(durMs)*time.Millisecond, chunkKB*1024)
	case "tcp_down":
		clientBytes, elapsed, err = runTCPClientDownload(ctx, dataAddr, streams, time.Duration(durMs)*time.Millisecond, chunkKB*1024)
	case "udp_up":
		clientBytes, elapsed, err = runUDPClientUpload(ctx, dataAddr, ready.SessionTag, time.Duration(durMs)*time.Millisecond, chunkKB*1024)
	default:
		return ClientSummary{}, fmt.Errorf("unsupported mode: %s", cfg.Mode)
	}
	if err != nil {
		return ClientSummary{}, err
	}

	if !scanner.Scan() {
		return ClientSummary{}, errors.New("missing server stats")
	}
	var stats ControlMsg
	if err := json.Unmarshal(scanner.Bytes(), &stats); err != nil {
		return ClientSummary{}, fmt.Errorf("decode stats: %w", err)
	}
	if stats.Type == "error" {
		return ClientSummary{}, errors.New(stats.Error)
	}

	serverElapsed := time.Duration(stats.ElapsedMs) * time.Millisecond
	if serverElapsed <= 0 {
		serverElapsed = elapsed
	}

	return ClientSummary{
		Mode:            cfg.Mode,
		ClientBytes:     clientBytes,
		ServerBytes:     stats.Bytes,
		ClientMbps:      CalcMbps(clientBytes, elapsed),
		ServerMbps:      CalcMbps(stats.Bytes, serverElapsed),
		PacketsReceived: stats.PacketsReceived,
		PacketsLost:     stats.PacketsLost,
		LossPercent:     stats.LossPercent,
		JitterUs:        stats.JitterUs,
		ElapsedMs:       elapsed.Milliseconds(),
	}, nil
}

func runTCPClientUpload(ctx context.Context, addr string, streams int, duration time.Duration, chunkSize int) (uint64, time.Duration, error) {
	testCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	var sent atomic.Uint64
	var wg sync.WaitGroup
	errCh := make(chan error, streams)
	start := time.Now()

	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var d net.Dialer
			c, err := d.DialContext(testCtx, "tcp", addr)
			if err != nil {
				errCh <- err
				return
			}
			defer c.Close()

			buf := make([]byte, chunkSize)
			for {
				if dl, ok := testCtx.Deadline(); ok {
					_ = c.SetWriteDeadline(dl)
				}
				n, err := c.Write(buf)
				if n > 0 {
					sent.Add(uint64(n))
				}
				if err != nil {
					if testCtx.Err() == nil {
						errCh <- err
					}
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	return sent.Load(), time.Since(start), firstError(errCh)
}

func runTCPClientDownload(ctx context.Context, addr string, streams int, duration time.Duration, chunkSize int) (uint64, time.Duration, error) {
	testCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	var recv atomic.Uint64
	var wg sync.WaitGroup
	errCh := make(chan error, streams)
	start := time.Now()

	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var d net.Dialer
			c, err := d.DialContext(testCtx, "tcp", addr)
			if err != nil {
				errCh <- err
				return
			}
			defer c.Close()

			buf := make([]byte, chunkSize)
			for {
				if dl, ok := testCtx.Deadline(); ok {
					_ = c.SetReadDeadline(dl)
				}
				n, err := c.Read(buf)
				if n > 0 {
					recv.Add(uint64(n))
				}
				if err != nil {
					if !errors.Is(err, io.EOF) && testCtx.Err() == nil {
						errCh <- err
					}
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	return recv.Load(), time.Since(start), firstError(errCh)
}

func runUDPClientUpload(ctx context.Context, addr string, sessionTag uint64, duration time.Duration, chunkSize int) (uint64, time.Duration, error) {
	testCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	var d net.Dialer
	c, err := d.DialContext(testCtx, "udp", addr)
	if err != nil {
		return 0, 0, fmt.Errorf("dial udp: %w", err)
	}
	defer c.Close()

	if uc, ok := c.(*net.UDPConn); ok {
		_ = uc.SetWriteBuffer(4 * 1024 * 1024)
	}

	pktSize := max(chunkSize, UDPHeaderSize+16)
	buf := make([]byte, pktSize)

	var (
		sentBytes uint64
		seq       uint64
	)
	start := time.Now()

	for {
		if testCtx.Err() != nil {
			break
		}
		if dl, ok := testCtx.Deadline(); ok {
			_ = c.SetWriteDeadline(dl)
		}

		hdr := UDPPacketHeader{
			SessionTag:   sessionTag,
			SeqNum:       seq,
			SendUnixNano: time.Now().UnixNano(),
		}
		EncodeUDPHeader(buf, hdr)

		n, err := c.Write(buf)
		if n > 0 {
			sentBytes += uint64(n)
			seq++
		}
		if err != nil {
			if testCtx.Err() != nil {
				break
			}
			var ne net.Error
			// UDP send buffers on fast links can temporarily report transient errors under burst load.
			if errors.As(err, &ne) && ne.Temporary() {
				continue
			}
			return sentBytes, time.Since(start), err
		}
	}

	return sentBytes, time.Since(start), nil
}

func firstError(ch <-chan error) error {
	for err := range ch {
		if err != nil {
			return err
		}
	}
	return nil
}
