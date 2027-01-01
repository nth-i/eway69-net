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
	mavlinkAddr := flag.String("mavlink-port", ":14550", "UDP MAVLink v1/v2 southbound listen address")
	coapAddr := flag.String("coap-port", ":5683", "UDP CoAP southbound listen address")
	mqttAddr := flag.String("mqtt-port", ":1883", "TCP MQTT v3.1.1 embedded broker listen address")
	opcuaAddr := flag.String("opcua-port", ":4840", "TCP OPC-UA industrial PLC bridge listen address")
	dbPath := flag.String("db", "eway69_edge_buffer.db", "SQLite Store-and-Forward database file")
	webhookURL := flag.String("webhook", "", "Optional upstream HTTP webhook URL")
	simulate := flag.Bool("simulate", false, "Run built-in background simulator alongside real listeners")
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

	// 1. Real MAVLink v1/v2 UDP Adapter (:14550)
	mavAdapter := adapters.NewMAVLinkUDPAdapter(*mavlinkAddr)
	go func() {
		if err := mavAdapter.Start(ctx, onFrame); err != nil {
			log.Printf("[adapter] MAVLink listener stopped: %v", err)
		}
	}()

	// 2. Real CoAP RFC-7252 / JSON UDP Adapter (:5683)
	coapAdapter := adapters.NewCoAPUDPAdapter(*coapAddr)
	go func() {
		if err := coapAdapter.Start(ctx, onFrame); err != nil {
			log.Printf("[adapter] CoAP listener stopped: %v", err)
		}
	}()

	// 3. Embedded MQTT v3.1.1 TCP Broker (:1883)
	mqttAdapter := adapters.NewMQTTBrokerAdapter(*mqttAddr)
	go func() {
		if err := mqttAdapter.Start(ctx, onFrame); err != nil {
			log.Printf("[adapter] MQTT broker stopped: %v", err)
		}
	}()

	// 4. Industrial OPC-UA PLC TCP Bridge (:4840)
	opcuaAdapter := adapters.NewOPCUABridgeAdapter(*opcuaAddr)
	go func() {
		if err := opcuaAdapter.Start(ctx, onFrame); err != nil {
			log.Printf("[adapter] OPC-UA bridge stopped: %v", err)
		}
	}()

	// Optional internal background simulator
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

	// Store-and-Forward Outage & Replay Control Endpoint
	mux.HandleFunc("/api/outage", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Outage bool `json:"outage"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON payload", http.StatusBadRequest)
			return
		}
		ctrl.SetSimulateOutage(req.Outage)
		if req.Outage {
			log.Printf("[controller] SIMULATED UPSTREAM OUTAGE ENABLED — buffering envelopes to SQLite")
		} else {
			log.Printf("[controller] UPSTREAM LINK RESTORED — replayed queued envelopes from SQLite")
		}
		w.Header().Set("Content-Type", "application/json")
		stats := ctrl.Stats()
		stats["ws_clients"] = hub.ClientCount()
		_ = json.NewEncoder(w).Encode(stats)
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		stats := ctrl.Stats()
		stats["ws_clients"] = hub.ClientCount()
		if ctrl.IsOutageSimulated() {
			stats["status"] = "UPSTREAM_OUTAGE_BUFFERING"
		} else {
			stats["status"] = "EDGE_ONLINE"
		}
		_ = json.NewEncoder(w).Encode(stats)
	})

	srv := &http.Server{
		Addr:    *httpAddr,
		Handler: mux,
	}

	go func() {
		log.Printf("==================================================")
		log.Printf(" eway69-net Edge Gateway v0.3 (Go — 4 Live Adapters + Store-and-Forward)")
		log.Printf(" Operator UI   : http://localhost%s", *httpAddr)
		log.Printf(" Live WS Stream: ws://localhost%s/ws/stream", *httpAddr)
		log.Printf(" MAVLink UDP   : udp://localhost%s", *mavlinkAddr)
		log.Printf(" CoAP UDP      : udp://localhost%s", *coapAddr)
		log.Printf(" MQTT Broker   : tcp://localhost%s", *mqttAddr)
		log.Printf(" OPC-UA Bridge : tcp://localhost%s", *opcuaAddr)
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
      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px;
      padding-bottom: 16px; border-bottom: 1px solid var(--border); margin-bottom: 20px;
    }
    .brand { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
    .brand h1 { font-size: 20px; font-weight: 700; letter-spacing: 0.5px; }
    .badge-live {
      display: inline-flex; align-items: center; gap: 6px;
      background: rgba(16, 185, 129, 0.15); color: var(--green);
      border: 1px solid rgba(16, 185, 129, 0.35);
      padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600;
    }
    .badge-outage {
      background: rgba(245, 158, 11, 0.18); color: var(--amber);
      border: 1px solid rgba(245, 158, 11, 0.45);
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); }
    .badge-outage .dot { background: var(--amber); }
    .header-actions { display: flex; align-items: center; gap: 12px; }
    .outage-btn {
      padding: 7px 13px; border-radius: 7px; font-size: 12px; font-weight: 700; cursor: pointer;
      border: 1px solid rgba(245, 158, 11, 0.5); background: rgba(245, 158, 11, 0.14); color: #fcd34d;
    }
    .outage-btn:hover { background: rgba(245, 158, 11, 0.25); }
    .outage-btn.restore {
      border-color: rgba(16, 185, 129, 0.6); background: rgba(16, 185, 129, 0.2); color: #6ee7b7;
    }
    .kpis {
      display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin-bottom: 20px;
    }
    .kpi {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; padding: 16px;
    }
    .kpi.buffering { border-color: rgba(245, 158, 11, 0.6); background: rgba(245, 158, 11, 0.06); }
    .kpi-label { font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.8px; }
    .kpi-value { font-size: 26px; font-weight: 700; margin-top: 6px; color: var(--text); }
    .kpi-sub { font-size: 11px; color: var(--muted); margin-top: 4px; }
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
    .row.replayed { border-left: 3px solid var(--green); }
    .row-top { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
    .pill {
      padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 700;
    }
    .p-SAFETY_CRITICAL_ATS { background: rgba(239,68,68,0.2); color: #fca5a5; border: 1px solid rgba(239,68,68,0.4); }
    .p-HIGH { background: rgba(245,158,11,0.2); color: #fcd34d; border: 1px solid rgba(245,158,11,0.4); }
    .p-STANDARD { background: rgba(56,189,248,0.2); color: #7dd3fc; border: 1px solid rgba(56,189,248,0.4); }
    .p-LOW_POWER { background: rgba(168,85,247,0.2); color: #d8b4fe; border: 1px solid rgba(168,85,247,0.4); }
    .status-replayed { color: var(--green); font-weight: 700; }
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
        <span class="badge-live" id="connBadge"><span class="dot"></span><span id="connStatus">CONNECTING WS...</span></span>
      </div>
      <div class="header-actions">
        <span style="font-size:12px;color:var(--muted);">MAVLink :14550 &bull; CoAP :5683 &bull; MQTT :1883 &bull; OPC-UA :4840</span>
        <button id="outageBtn" class="outage-btn" onclick="toggleOutage()">SIMULATE UPSTREAM OUTAGE</button>
      </div>
    </header>

    <section class="kpis">
      <div class="kpi"><div class="kpi-label">Delivered Envelopes</div><div class="kpi-value" id="kpiProcessed">0</div><div class="kpi-sub" id="kpiReplayed">Replayed from SQLite: 0</div></div>
      <div class="kpi" id="kpiBufferCard"><div class="kpi-label">SQLite Buffered Queue</div><div class="kpi-value" id="kpiBuffered">0</div><div class="kpi-sub">Store-and-Forward WAL</div></div>
      <div class="kpi"><div class="kpi-label">Rejected Frames</div><div class="kpi-value" id="kpiRejected">0</div><div class="kpi-sub">Zero-Trust ACL</div></div>
      <div class="kpi"><div class="kpi-label">Active WS Clients</div><div class="kpi-value" id="kpiClients">0</div><div class="kpi-sub">Northbound Egress</div></div>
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
        <div class="stream" id="stream"></div>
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

        <label>Device Token (Zero-Trust ACL)</label>
        <input id="inToken" value="ew69-uav-ats-key" />

        <label>Protocol</label>
        <input id="inProtocol" value="MAVLINK" />

        <label>Silo Origin</label>
        <input id="inOrigin" value="mavlink://u-space-corridor-south" />

        <label>JSON Data</label>
        <textarea id="inPayload" rows="4">{"sys_id": 42, "alt_m": 118.4, "battery_pct": 89, "mode": "AUTO_MISSION"}</textarea>

        <button class="primary" onclick="sendFrame()">DISPATCH TO /INGEST →</button>
        <div class="status-msg" id="injectStatus"></div>
      </div>
    </div>
  </div>

  <script>
    let activeFilter = "ALL";
    let paused = false;
    let isOutage = false;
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

    async function toggleOutage() {
      try {
        const res = await fetch("/api/outage", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ outage: !isOutage })
        });
        if (!res.ok) return;
        const data = await res.json();
        updateOutageUI(Boolean(data.upstream_outage), data.buffered_queue ?? 0);
        refreshHealth();
      } catch (_) {}
    }

    function updateOutageUI(outage, bufferedCount) {
      isOutage = outage;
      const btn = document.getElementById("outageBtn");
      const badge = document.getElementById("connBadge");
      const status = document.getElementById("connStatus");
      const bufCard = document.getElementById("kpiBufferCard");

      if (isOutage) {
        btn.textContent = "RESTORE LINK & REPLAY BUFFER (" + bufferedCount + ")";
        btn.classList.add("restore");
        badge.classList.add("badge-outage");
        status.textContent = "UPSTREAM OUTAGE • BUFFERING TO SQLITE";
        bufCard.classList.add("buffering");
      } else {
        btn.textContent = "SIMULATE UPSTREAM OUTAGE";
        btn.classList.remove("restore");
        badge.classList.remove("badge-outage");
        status.textContent = "EDGE_ONLINE • 4 LISTENERS ACTIVE";
        bufCard.classList.remove("buffering");
      }
    }

    function applyPreset() {
      const p = document.getElementById("presetSelect").value;
      const presets = {
        MAVLINK: {
          token: "ew69-uav-ats-key",
          proto: "MAVLINK",
          origin: "mavlink://u-space-corridor-south",
          payload: '{"sys_id": 42, "alt_m": 118.4, "battery_pct": 89, "mode": "AUTO_MISSION"}'
        },
        OPCUA: {
          token: "ew69-plc-edge-01",
          proto: "OPCUA",
          origin: "opcua://plant-plc-02",
          payload: '{"node": "ns=2;s=TurbineRPM", "rpm": 3420, "temp_c": 64.2}'
        },
        COAP: {
          token: "ew69-dev-token",
          proto: "COAP",
          origin: "coap://field-gateway-09",
          payload: '{"soil_moisture": 31.8, "ambient_c": 29.4, "rssi": -72}'
        },
        MQTT: {
          token: "ew69-dev-token",
          proto: "MQTT",
          origin: "mqtt://factory-edge-07",
          payload: '{"line": "SMT-A", "throughput_hr": 1480, "status": "NOMINAL"}'
        }
      };
      document.getElementById("inToken").value = presets[p].token;
      document.getElementById("inProtocol").value = presets[p].proto;
      document.getElementById("inOrigin").value = presets[p].origin;
      document.getElementById("inPayload").value = presets[p].payload;
    }

    async function sendFrame() {
      const statusEl = document.getElementById("injectStatus");
      try {
        const body = {
          device_token: document.getElementById("inToken").value.trim(),
          protocol: document.getElementById("inProtocol").value.trim(),
          silo: document.getElementById("inOrigin").value.trim(),
          data: JSON.parse(document.getElementById("inPayload").value)
        };
        const res = await fetch("/ingest", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body)
        });
        if (!res.ok) throw new Error(await res.text());
        const env = await res.json();
        statusEl.style.color = env.status === "BUFFERED" ? "var(--amber)" : "var(--green)";
        statusEl.textContent = env.status === "BUFFERED"
          ? "Queued " + (env.envelope_id || "frame") + " in SQLite [BUFFERED]"
          : "Stitched " + (env.envelope_id || "frame") + " [" + (env.priority || "OK") + "]";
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
        const buffered = data.buffered_queue ?? 0;
        document.getElementById("kpiProcessed").textContent = data.processed_envelopes ?? 0;
        document.getElementById("kpiReplayed").textContent = "Replayed from SQLite: " + (data.replayed_envelopes ?? 0);
        document.getElementById("kpiBuffered").textContent = buffered;
        document.getElementById("kpiRejected").textContent = data.rejected_frames ?? 0;
        document.getElementById("kpiClients").textContent = data.ws_clients ?? 0;
        updateOutageUI(Boolean(data.upstream_outage), buffered);
      } catch (_) {}
    }

    function connectWS() {
      const proto = location.protocol === "https:" ? "wss:" : "ws:";
      const ws = new WebSocket(proto + "//" + location.host + "/ws/stream");
      const statusBadge = document.getElementById("connStatus");

      ws.onopen = () => {
        statusBadge.textContent = "EDGE_ONLINE • 4 LISTENERS ACTIVE";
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
          const isRep = env.status === "REPLAYED_OK";
          row.className = isRep ? "row replayed" : "row";
          const prio = env.priority || "STANDARD";
          const statusClass = isRep ? "status-replayed" : "";
          row.innerHTML =
            '<div class="row-top">' +
              '<div><strong>' + (env.envelope_id || "env") + '</strong> &bull; <span style="color:var(--accent)">' + (env.silo_origin || p) + '</span></div>' +
              '<div><span class="pill p-' + prio + '">' + prio + '</span> <span class="' + statusClass + '" style="margin-left:6px;">' + (env.status || "OK") + '</span></div>' +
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
    setInterval(refreshHealth, 1500);
  </script>
</body>
</html>`
