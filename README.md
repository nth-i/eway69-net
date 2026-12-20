# eway69-net — Multi-Protocol Edge Gateway Prototype (Go)

**"Edge Begins in eway69"** — Connecting the Dots & Stitching the Silos at the Edge.

## Project Structure

```text
eway69-net/
├── cmd/
│   └── gateway/
│       └── main.go              # CLI entrypoint (--port, --coap-port, --simulate)
├── internal/
│   ├── envelope/
│   │   └── envelope.go          # Canonical telemetry envelope & priority lanes
│   ├── buffer/
│   │   └── sqlite_buffer.go     # Pure-Go SQLite Store-and-Forward persistence
│   ├── controller/
│   │   └── controller.go        # Thin Edge Controller (mTLS/token check, normalization, routing)
│   ├── adapters/
│   │   ├── adapter.go           # Pluggable IngressAdapter interface
│   │   ├── coap_udp.go          # Real UDP/CoAP listener (port 5683)
│   │   ├── mqtt_opcua_mavlink.go# MQTT, OPC UA & MAVLink adapter stubs + Silo Simulator
│   └── egress/
│       └── hub.go               # WebSocket live stream (/ws/stream) + Webhook delivery
├── go.mod
└── README.md
```

## Quick Start (Once Go 1.22+ is Installed)

1. **Install Go** from https://go.dev/dl/ (Windows `.msi` installer adds `go` to your PATH automatically).
2. **Download dependencies:**
   ```powershell
   cd C:\my\me\Tech\projects\eway69-net
   go mod tidy
   ```
3. **Run the Edge Gateway with built-in 4-protocol simulator (MQTT, CoAP, OPC UA, MAVLink):**
   ```powershell
   go run ./cmd/gateway --simulate
   ```
4. **Endpoints exposed locally:**
   - **Health & Metrics:** `http://localhost:8069/health`
   - **Live Telemetry WebSocket (for `eway69.online`):** `ws://localhost:8069/ws/stream`
   - **HTTP Southbound Ingest:** `POST http://localhost:8069/ingest`
   - **Real UDP CoAP Southbound Listener:** `udp://localhost:5683`

## Testing Real UDP CoAP Ingress (Without Simulator)
Send a raw JSON/CoAP-style packet over UDP port `5683` from PowerShell:
```powershell
$udp = New-Object System.Net.Sockets.UdpClient
$bytes = [Text.Encoding]::UTF8.GetBytes('{"device_token":"ew69-dev-token","silo":"coap://field-node-12","protocol":"COAP","data":{"moisture_pct":32.4,"battery_v":3.6}}')
$udp.Send($bytes, $bytes.Length, "127.0.0.1", 5683)
$udp.Close()
```
