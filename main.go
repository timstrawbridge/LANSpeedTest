package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"lanspeedtest/internal/nettest"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	serverMode := flag.Bool("server", false, "run in server listener mode")
	listenAddr := flag.String("listen", ":5201", "server control listen address")
	targetAddr := flag.String("client", "", "client target server address (host:port)")
	mode := flag.String("mode", "tcp_up", "test mode: tcp_up, tcp_down, udp_up")
	streams := flag.Int("streams", 4, "number of concurrent TCP streams")
	duration := flag.Duration("duration", 5*time.Second, "test duration")
	chunkKB := flag.Int("chunk-kb", 128, "buffer/packet size in KiB")
	asJSON := flag.Bool("json", false, "output client result as JSON")
	dataPort := flag.Int("data-port", 0, "fixed server data port (0 for ephemeral)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *serverMode {
		srv := &nettest.Server{ListenAddr: *listenAddr, DataPort: *dataPort}
		fmt.Printf("Listening for control connections on %s...\n", *listenAddr)
		if err := srv.Run(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "server error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if *targetAddr == "" {
		fmt.Fprintln(os.Stderr, "specify --server or --client <host:port>")
		flag.Usage()
		os.Exit(2)
	}

	summary, err := nettest.RunClient(ctx, nettest.ClientConfig{
		ServerAddr: *targetAddr,
		Mode:       *mode,
		Streams:    *streams,
		Duration:   *duration,
		ChunkKB:    *chunkKB,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "client error: %v\n", err)
		os.Exit(1)
	}

	if *asJSON {
		enc, _ := json.MarshalIndent(summary, "", "  ")
		fmt.Println(string(enc))
		return
	}

	fmt.Printf("Mode:          %s\n", summary.Mode)
	fmt.Printf("Client Rate:   %.2f Mbps (%d bytes)\n", summary.ClientMbps, summary.ClientBytes)
	fmt.Printf("Server Rate:   %.2f Mbps (%d bytes)\n", summary.ServerMbps, summary.ServerBytes)
	if summary.Mode == "udp_up" {
		fmt.Printf("UDP Packets:   recv=%d lost=%d (%.2f%%)\n", summary.PacketsReceived, summary.PacketsLost, summary.LossPercent)
		fmt.Printf("UDP Jitter:    %.1f us\n", summary.JitterUs)
	}
	fmt.Printf("Elapsed:       %d ms\n", summary.ElapsedMs)
}
