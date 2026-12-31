package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nth-i/eway69-net/internal/adapters"
	"github.com/nth-i/eway69-net/internal/buffer"
	"github.com/nth-i/eway69-net/internal/controller"
	"github.com/nth-i/eway69-net/internal/egress"
	"github.com/nth-i/eway69-net/internal/envelope"
)

func main() {
	httpAddr := flag.String("port", ":8069", "HTTP & WebSocket listen address")
	coapAddr := flag.String("coap-port", ":5683", "UDP CoAP southbound listen address")
	dbPath := flag.String("db", "eway69_edge_buffer.db", "SQLite Store-and-Forward database file")
	webhookURL := flag.String("webhook", "", "Optional upstream HTTP webhook URL")
	simulate := flag.Bool("simulate", true, "Run built-in MQTT/CoAP/OPC-UA/MAVLink simulator")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	buf, err := buffer.NewSQLiteBuffer(*dbPath)
	if err != nil {
		log.Fatalf("failed to initialize SQLite buffer: %v", err)
	}
	defer buf.Close()

	hub := egress.NewNorthboundHub(*webhookURL)
	ctrl := controller.NewThinController(buf, hub)

	onFrame := func(frame envelope.RawFrame) {
		env, err := ctrl.Ingest(frame)
		if err != nil {
			log.Printf("[controller] rejected frame from %s: %v", frame.SiloOrigin, err)
			return
		}
		log.Printf("[stitched] %s | %s | priority=%s | status=%s",
			env.EnvelopeID, env.SiloOrigin, env.Priority, env.Status)
	}

	// Start real UDP CoAP adapter
	coapAdapter := adapters.NewCoAPUDPAdapter(*coapAddr)
	go func() {
		if err := coapAdapter.Start(ctx, onFrame); err != nil {
			log.Printf("[adapter] CoAP listener stopped: %v", err)
		}
	}()

	// Start multi-protocol simulator if enabled
	if *simulate {
		sim := adapters.NewMultiProtocolSimulator(2 * time.Second)
		go func() {
			_ = sim.Start(ctx, onFrame)
		}()
	}

	mux := http.NewServeMux()

	// Embedded Live Operator Console
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(operatorConsoleHTML))
	})

	mux.HandleFunc("/ws/stream", hub.ServeWS)

	mux.HandleFunc("/ingest", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var frame envelope.RawFrame
		if err := json.NewDecoder(r.Body).Decode(&frame); err != nil {
			http.Error(w, "invalid JSON frame", http.StatusBadRequest)
			return
		}
		frame.ReceivedAt = time.Now().UTC()
		env, err := ctrl.Ingest(frame)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(env)
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		stats := ctrl.Stats()
		stats["ws_clients"] = hub.ClientCount()
		stats["status"] = "EDGE_ONLINE"
		_ = json.NewEncoder(w).Encode(stats)
	})

	srv := &http.Server{
		Addr:    *httpAddr,
		Handler: mux,
	}

	go func() {
		log.Printf("==================================================")
		log.Printf(" eway69-net Edge Gateway v0.1 (Go)")
		log.Printf(" Operator UI   : http://localhost%s", *httpAddr)
		log.Printf(" Live WS Stream: ws://localhost%s/ws/stream", *httpAddr)
		log.Printf(" CoAP UDP Port : udp://localhost%s", *coapAddr)
		log.Printf("==================================================")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down eway69-net gateway cleanly...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
}

const operatorConsoleHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>eway69-net | Edge Fabric Operator Console</title>
  <style>
    :root {
      --bg: #0b0f17;
      --panel: #111827;
      --panel-alt: #161f32;
      --border: #1f2937;
      --text: #f3f4f6;
      --muted: #9ca3af;
      --accent: #38bdf8;
      --green: #10b981;
      --amber: #f59e0b;
      --red: #ef4444;
      --purple: #a855f7;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, monospace;
      background: var(--bg);
      color: var(--text);
      padding: 20px;
    }
    .container { max-width: 1280px; margin: 0 auto; }
    header {
      display: flex; justify-content: space-between; align-items: center;
      padding-bottom: 16px; border-bottom: 1px solid var(--border); margin-bottom: 20px;
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .brand h1 { font-size: 20px; font-weight: 700; letter-spacing: 0.5px; }
    .badge-live {
      display: inline-flex; align-items: center; gap: 6px;
      background: rgba(16, 185, 129, 0.15); color: var(--green);
      border: 1px solid rgba(16, 185, 129, 0.35);
      padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600;
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); }
    .kpis {
      display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin-bottom: 20px;
    }
    .kpi {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; padding: 16px;
    }
    .kpi-label { font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.8px; }
    .kpi-value { font-size: 26px; font-weight: 700; margin-top: 6px; color: var(--text); }
    .grid { display: grid; grid-template-columns: 2fr 1fr; gap: 16px; }
    .card {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; padding: 16px;
    }
    .card-header {
      display: flex; justify-content: space-between; align-items: center;
      margin-bottom: 14px; padding-bottom: 10px; border-bottom: 1px solid var(--border);
    }
    .card-title { font-size: 14px; font-weight: 600; color: var(--accent); }
    .filters { display: flex; gap: 6px; flex-wrap: wrap; }
    button {
      background: var(--panel-alt); color: var(--text);
      border: 1px solid var(--border); border-radius: 6px;
      padding: 5px 10px; font-size: 12px; cursor: pointer;
    }
    button:hover { border-color: var(--accent); }
    button.active { background: var(--accent); color: #05101c; font-weight: 700; border-color: var(--accent); }
    button.primary {
      background: var(--accent); color: #05101c; font-weight: 700;
      border: none; padding: 9px 14px; width: 100%; margin-top: 10px;
    }
    .stream {
      max-height: 520px; overflow-y: auto; display: flex; flex-direction: column; gap: 8px;
    }
    .row {
      background: var(--panel-alt); border: 1px solid var(--border);
      border-radius: 8px; padding: 10px 12px; font-size: 12px;
    }
    .row-top { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
    .pill {
      padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 700;
    }
    .p-SAFETY_CRITICAL_ATS { background: rgba(239,68,68,0.2); color: #fca5a5; border: 1px solid rgba(239,68,68,0.4); }
    .p-HIGH { background: rgba(245,158,11,0.2); color: #fcd34d; border: 1px solid rgba(245,158,11,0.4); }
    .p-STANDARD { background: rgba(56,189,248,0.2); color: #7dd3fc; border: 1px solid rgba(56,189,248,0.4); }
    .p-LOW_POWER { background: rgba(168,85,247,0.2); color: #d8b4fe; border: 1px solid rgba(168,85,247,0.4); }
    .payload {
      color: var(--muted); white-space: pre-wrap; word-break: break-all;
      font-size: 11px; background: rgba(0,0,0,0.25); padding: 6px 8px; border-radius: 4px;
    }
    label { display: block; font-size: 11px; color: var(--muted); margin-top: 10px; margin-bottom: 4px; }
    select, input, textarea {
      width: 100%; background: var(--bg); color: var(--text);
      border: 1px solid var(--border); border-radius: 6px;
      padding: 8px; font-family: monospace; font-size: 12px;
    }
    .status-msg { margin-top: 8px; font-size: 12px; color: var(--green); min-height: 18px; }
    @media (max-width: 900px) {
      .kpis { grid-template-columns: repeat(2, 1fr); }
      .grid { grid-template-columns: 1fr; }
    }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div class="brand">
        <h1>eway69-net <span style="color:var(--accent);font-weight:400;">// Edge Fabric Console</span></h1>
        <span class="badge-live"><span class="dot"></span><span id="connStatus">CONNECTING WS...</span></span>
      </div>
      <div style="font-size:12px;color:var(--muted);">CoAP UDP :5683 &bull; WS /ws/stream &bull; SQLite Store-and-Forward</div>
    </header>

    <section class="kpis">
      <div class="kpi"><div class="kpi-label">Processed Envelopes</div><div class="kpi-value" id="kpiProcessed">0</div></div>
      <div class="kpi"><div class="kpi-label">SQLite Buffered Queue</div><div class="kpi-value" id="kpiBuffered">0</div></div>
      <div class="kpi"><div class="kpi-label">Rejected Frames</div><div class="kpi-value" id="kpiRejected">0</div></div>
      <div class="kpi"><div class="kpi-label">Active WS Clients</div><div class="kpi-value" id="kpiClients">0</div></div>
    </section>

    <div class="grid">
      <div class="card">
        <div class="card-header">
          <span class="card-title">LIVE STITCHED TELEMETRY ENVELOPES</span>
          <div class="filters">
            <button class="active" onclick="setFilter('ALL', this)">ALL</button>
            <button onclick="setFilter('MAVLINK', this)">MAVLINK</button>
            <button onclick="setFilter('OPCUA', this)">OPCUA</button>
            <button onclick="setFilter('COAP', this)">COAP</button>
            <button onclick="setFilter('MQTT', this)">MQTT</button>
            <button id="pauseBtn" onclick="togglePause()">PAUSE</button>
            <button onclick="clearStream()">CLEAR</button>
          </div>
        </div>
        <div id="stream" class="stream"></div>
      </div>

      <div class="card">
        <div class="card-header">
          <span class="card-title">MANUAL /INGEST FRAME INJECTOR</span>
        </div>
        <label>Preset Silo Template</label>
        <select id="presetSelect" onchange="applyPreset()">
          <option value="MAVLINK">MAVLink — U-Space Corridor Drone</option>
          <option value="OPCUA">OPC UA — Plant PLC Telemetry</option>
          <option value="COAP">CoAP — Field Sensor Gateway</option>
          <option value="MQTT">MQTT — Factory Edge Node</option>
        </select>

        <label>Protocol</label>
        <input id="inProtocol" value="MAVLINK" />

        <label>Silo Origin</label>
        <input id="inOrigin" value="mavlink://u-space-corridor-south" />

        <label>JSON Payload</label>
        <textarea id="inPayload" rows="5">{"sys_id": 42, "alt_m": 118.4, "battery_pct": 89, "mode": "AUTO_MISSION"}</textarea>

        <button class="primary" onclick="sendFrame()">DISPATCH TO /INGEST &rarr;</button>
        <div id="injectStatus" class="status-msg"></div>
      </div>
    </div>
  </div>

  <script>
    let activeFilter = "ALL";
    let paused = false;
    const maxRows = 60;

    function setFilter(proto, btn) {
      activeFilter = proto;
      document.querySelectorAll(".filters button").forEach(b => {
        if (b.id !== "pauseBtn") b.classList.remove("active");
      });
      btn.classList.add("active");
    }

    function togglePause() {
      paused = !paused;
      const btn = document.getElementById("pauseBtn");
      btn.textContent = paused ? "RESUME" : "PAUSE";
      btn.classList.toggle("active", paused);
    }

    function clearStream() {
      document.getElementById("stream").innerHTML = "";
    }

    function applyPreset() {
      const p = document.getElementById("presetSelect").value;
      const presets = {
        MAVLINK: {
          proto: "MAVLINK",
          origin: "mavlink://u-space-corridor-south",
          payload: '{"sys_id": 42, "alt_m": 118.4, "battery_pct": 89, "mode": "AUTO_MISSION"}'
        },
        OPCUA: {
          proto: "OPCUA",
          origin: "opcua://plant-plc-02",
          payload: '{"node": "ns=2;s=TurbineRPM", "rpm": 3420, "temp_c": 64.2}'
        },
        COAP: {
          proto: "COAP",
          origin: "coap://field-gateway-09",
          payload: '{"soil_moisture": 31.8, "ambient_c": 29.4, "rssi": -72}'
        },
        MQTT: {
          proto: "MQTT",
          origin: "mqtt://factory-edge-07",
          payload: '{"line": "SMT-A", "throughput_hr": 1480, "status": "NOMINAL"}'
        }
      };
      document.getElementById("inProtocol").value = presets[p].proto;
      document.getElementById("inOrigin").value = presets[p].origin;
      document.getElementById("inPayload").value = presets[p].payload;
    }

    async function sendFrame() {
      const statusEl = document.getElementById("injectStatus");
      try {
        const body = {
          protocol: document.getElementById("inProtocol").value.trim(),
          silo_origin: document.getElementById("inOrigin").value.trim(),
          payload: JSON.parse(document.getElementById("inPayload").value)
        };
        const res = await fetch("/ingest", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body)
        });
        if (!res.ok) throw new Error(await res.text());
        const env = await res.json();
        statusEl.style.color = "var(--green)";
        statusEl.textContent = "Stitched " + (env.envelope_id || "frame") + " [" + (env.priority || "OK") + "]";
        refreshHealth();
      } catch (err) {
        statusEl.style.color = "var(--red)";
        statusEl.textContent = "Error: " + err.message;
      }
    }

    async function refreshHealth() {
      try {
        const res = await fetch("/health");
        const data = await res.json();
        document.getElementById("kpiProcessed").textContent = data.processed_envelopes ?? 0;
        document.getElementById("kpiBuffered").textContent = data.buffered_queue ?? 0;
        document.getElementById("kpiRejected").textContent = data.rejected_frames ?? 0;
        document.getElementById("kpiClients").textContent = data.ws_clients ?? 0;
      } catch (_) {}
    }

    function connectWS() {
      const proto = location.protocol === "https:" ? "wss:" : "ws:";
      const ws = new WebSocket(proto + "//" + location.host + "/ws/stream");
      const statusBadge = document.getElementById("connStatus");

      ws.onopen = () => {
        statusBadge.textContent = "EDGE_ONLINE \u2022 WS STREAMING";
        refreshHealth();
      };

      ws.onmessage = (evt) => {
        if (paused) return;
        try {
          const env = JSON.parse(evt.data);
          const p = (env.protocol || "").toUpperCase();
          if (activeFilter !== "ALL" && p !== activeFilter) return;

          const stream = document.getElementById("stream");
          const row = document.createElement("div");
          row.className = "row";
          const prio = env.priority || "STANDARD";
          row.innerHTML =
            '<div class="row-top">' +
              '<span><strong>' + (env.envelope_id || "env") + '</strong> &bull; ' + (env.silo_origin || p) + '</span>' +
              '<span class="pill p-' + prio + '">' + prio + ' &bull; ' + (env.status || "OK") + '</span>' +
            '</div>' +
            '<div class="payload">' + JSON.stringify(env) + '</div>';

          stream.prepend(row);
          while (stream.children.length > maxRows) {
            stream.removeChild(stream.lastChild);
          }
        } catch (_) {}
      };

      ws.onclose = () => {
        statusBadge.textContent = "RECONNECTING...";
        setTimeout(connectWS, 2000);
      };
    }

    connectWS();
    setInterval(refreshHealth, 2000);
  </script>
</body>
</html>`
