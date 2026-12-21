# lanspeedtest

A single-binary, zero-install LAN speed test tool in Go for Windows, Linux, and macOS. It uses a TCP JSON-line control channel and dedicated TCP/UDP data streams to measure `tcp_up`, `tcp_down`, and `udp_up` (including packet loss and jitter).

## Project Structure

```text
lanspeedtest/
├── go.mod
├── main.go
├── README.md
└── internal/
    └── nettest/
        ├── proto.go
        ├── server.go
        └── client.go

```

## Running the software         
The software works on Linux, Mac and Windows 64-bit.

### Starting the Server
``` ./lanspeedtest --server --listen :5201 --data-port 5202 ```


### Client setup
#### TCP upload (client -> server)
``` ./lanspeedtest --client 192.168.1.50:5201 --mode tcp_up --streams 4 --duration 5s --chunk-kb 128 ```

#### TCP download (server -> client)
``` ./lanspeedtest --client 192.168.1.50:5201 --mode tcp_down --streams 4 --duration 5s --chunk-kb 128 ```

#### UDP upload with packet loss and jitter
``` ./lanspeedtest --client 192.168.1.50:5201 --mode udp_up --duration 5s --chunk-kb 1 ```

#### JSON output
``` ./lanspeedtest --client 192.168.1.50:5201 --mode tcp_down --json ```

#### 
On Windows use a "\" instead of a "/". Also the name of the program will change -- ```.\lanspeedtest-windows-amd64 ```



| Flag	| Default	| Description |
| :--- | :--- | :--- |
| --server	| false	| Run in server listener mode |
| --listen	| :5201	| Server control listen address (host:port or :port) |
| --client	| ""	| Target server address (host:port) to test against | 
| --mode	| tcp_up	| Test mode: tcp_up, tcp_down, or udp_up |
| --streams	| 4	| Number of concurrent TCP streams (1–64) |
| --duration | 5s	| Test duration (e.g., 5s, 10s, 30s) |
| --chunk-kb	| 128	| Buffer or UDP packet size in KiB (1–4096) |
| --json	| false	| Print client test results as formatted JSON |