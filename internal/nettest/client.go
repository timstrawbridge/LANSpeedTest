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
	ServerAddr string
	Mode       string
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

func stageErr(stage string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("[%s] %w", stage, err)
}

func RunClient(ctx context.Context, cfg ClientConfig) (ClientSummary, error) {
	var d net.Dialer
	ctrlConn, err := d.DialContext(ctx, "tcp", cfg.ServerAddr)
	if err != nil {
		return ClientSummary{}, stageErr("control connect", err)
	}
	defer ctrlConn.Close()

	send := func(stage string, msg ControlMsg) error {
		if err := ctrlConn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return stageErr(stage, err)
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return stageErr(stage, err)
		}
		b = append(b, '\n')
		if _, err := ctrlConn.Write(b); err != nil {
			return stageErr(stage, err)
		}
		return nil
	}

	scanner := bufio.NewScanner(ctrlConn)
	scanner.Buffer(make([]byte, 4096), 64*1024)

	readCtrl := func(stage string) ([]byte, error) {
		if err := ctrlConn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return nil, stageErr(stage, err)
		}
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				return nil, stageErr(stage, err)
			}
			return nil, stageErr(stage, errors.New("unexpected EOF from server"))
		}
		return scanner.Bytes(), nil
	}

	if err := send("control write (hello)", ControlMsg{Type: "hello", Proto: ProtoVersion}); err != nil {
		return ClientSummary{}, err
	}
	welcomeRaw, err := readCtrl("control read (welcome)")
	if err != nil {
		return ClientSummary{}, err
	}
	var welcome ControlMsg
	if err := json.Unmarshal(welcomeRaw, &welcome); err != nil {
		return ClientSummary{}, stageErr("control read (welcome)", err)
	}
	if welcome.Type == "error" {
		return ClientSummary{}, stageErr("control handshake", errors.New(welcome.Error))
	}

	streams := clamp(cfg.Streams, 1, 64)
	chunkKB := clamp(cfg.ChunkKB, 1, 4096)
	durMs := max(int(cfg.Duration.Milliseconds()), 100)

	if err := send("control write (start)", ControlMsg{
		Type:       "start",
		Mode:       cfg.Mode,
		Streams:    streams,
		DurationMs: durMs,
		ChunkKB:    chunkKB,
	}); err != nil {
		return ClientSummary{}, err
	}

	readyRaw, err := readCtrl("control read (ready)")
	if err != nil {
		return ClientSummary{}, err
	}
	var ready ControlMsg
	if err := json.Unmarshal(readyRaw, &ready); err != nil {
		return ClientSummary{}, stageErr("control read (ready)", err)
	}
	if ready.Type == "error" {
		return ClientSummary{}, stageErr("control start", errors.New(ready.Error))
	}

	host, _, err := net.SplitHostPort(cfg.ServerAddr)
	if err != nil {
		return ClientSummary{}, stageErr("control address parse", err)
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
		return ClientSummary{}, stageErr("client config", fmt.Errorf("unsupported mode: %s", cfg.Mode))
	}
	if err != nil {
		return ClientSummary{}, err
	}

	statsRaw, err := readCtrl("control read (stats)")
	if err != nil {
		return ClientSummary{}, err
	}
	var stats ControlMsg
	if err := json.Unmarshal(statsRaw, &stats); err != nil {
		return ClientSummary{}, stageErr("control read (stats)", err)
	}
	if stats.Type == "error" {
		return ClientSummary{}, stageErr("server session", errors.New(stats.Error))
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
				if testCtx.Err() == nil {
					errCh <- stageErr("data port dial", err)
				}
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
						errCh <- stageErr("data write", err)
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
				if testCtx.Err() == nil {
					errCh <- stageErr("data port dial", err)
				}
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
						errCh <- stageErr("data read", err)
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
		if testCtx.Err() != nil {
			return 0, 0, nil
		}
		return 0, 0, stageErr("data port dial", err)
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
			if errors.As(err, &ne) && ne.Temporary() {
				continue
			}
			return sentBytes, time.Since(start), stageErr("data write", err)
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
