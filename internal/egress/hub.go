package egress

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nth-i/eway69-net/internal/envelope"
)

// NorthboundHub broadcasts canonical envelopes to connected WebSocket clients
// (such as eway69.online) and optionally forwards to an upstream webhook URL.
type NorthboundHub struct {
	mu         sync.RWMutex
	clients    map[*websocket.Conn]bool
	upgrader   websocket.Upgrader
	WebhookURL string
	httpClient *http.Client
}

func NewNorthboundHub(webhookURL string) *NorthboundHub {
	return &NorthboundHub{
		clients: make(map[*websocket.Conn]bool),
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
		WebhookURL: webhookURL,
		httpClient: &http.Client{Timeout: 3 * time.Second},
	}
}

// ServeWS upgrades HTTP requests to live WebSocket telemetry streams.
func (h *NorthboundHub) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[egress:ws] upgrade failed: %v", err)
		return
	}

	h.mu.Lock()
	h.clients[conn] = true
	h.mu.Unlock()
	log.Printf("[egress:ws] client connected (%s)", r.RemoteAddr)

	defer func() {
		h.mu.Lock()
		delete(h.clients, conn)
		h.mu.Unlock()
		_ = conn.Close()
		log.Printf("[egress:ws] client disconnected (%s)", r.RemoteAddr)
	}()

	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

// Dispatch implements controller.Dispatcher.
func (h *NorthboundHub) Dispatch(env envelope.Envelope) error {
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}

	// Optional upstream webhook delivery (triggers SQLite Store-and-Forward if unreachable)
	if h.WebhookURL != "" {
		resp, err := h.httpClient.Post(h.WebhookURL, "application/json", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
	}

	h.mu.RLock()
	defer h.mu.RUnlock()
	for conn := range h.clients {
		if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
			log.Printf("[egress:ws] write error: %v", err)
		}
	}
	return nil
}

func (h *NorthboundHub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}
