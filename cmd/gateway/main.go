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
		log.Printf(" HTTP / Ingest : http://localhost%s", *httpAddr)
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
