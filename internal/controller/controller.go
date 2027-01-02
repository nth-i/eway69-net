package controller

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nth-i/eway69-net/internal/buffer"
	"github.com/nth-i/eway69-net/internal/egress"
	"github.com/nth-i/eway69-net/internal/envelope"
)

// PolicyRule defines the dynamic routing priority and northbound targets for a protocol.
type PolicyRule struct {
	Protocol string            `json:"protocol"`
	Priority envelope.Priority `json:"priority"`
	Targets  []string          `json:"targets"`
}

// ThinController enforces zero-trust token validation, dynamic priority policy routing,
// SQLite store-and-forward resilience, and an in-memory telemetry ring buffer for MCP queries.
type ThinController struct {
	buf           *buffer.SQLiteBuffer
	hub           *egress.NorthboundHub
	allowedTokens map[string]bool

	mu       sync.RWMutex
	policies map[string]PolicyRule
	recent   []envelope.Envelope
	maxRing  int

	simulatedOutage atomic.Bool
	processedCount  atomic.Int64
	rejectedCount   atomic.Int64
	replayedCount   atomic.Int64
}

func NewThinController(buf *buffer.SQLiteBuffer, hub *egress.NorthboundHub) *ThinController {
	return &ThinController{
		buf: buf,
		hub: hub,
		allowedTokens: map[string]bool{
			"ew69-uav-ats-key":         true,
			"ew69-plc-edge-01":         true,
			"ew69-dev-token":           true,
			"ew69-mavlink-edge-token":  true,
			"ew69-coap-edge-token":     true,
			"ew69-mqtt-edge-token":     true,
			"ew69-opcua-edge-token":    true,
		},
		policies: map[string]PolicyRule{
			"MAVLINK": {
				Protocol: "MAVLINK",
				Priority: envelope.PrioritySafetyCriticalATS,
				Targets:  []string{"eway69.online/live-airspace", "ats://corridor-monitor"},
			},
			"OPCUA": {
				Protocol: "OPCUA",
				Priority: envelope.PriorityHigh,
				Targets:  []string{"eway69.online/stream", "grpc://mes-analytics"},
			},
			"MQTT": {
				Protocol: "MQTT",
				Priority: envelope.PriorityStandard,
				Targets:  []string{"eway69.online/stream", "webhook://erp-silo"},
			},
			"COAP": {
				Protocol: "COAP",
				Priority: envelope.PriorityLowPower,
				Targets:  []string{"eway69.online/stream", "mqtt://field-cloud"},
			},
		},
		recent:  make([]envelope.Envelope, 0, 50),
		maxRing: 50,
	}
}

func (c *ThinController) SetSimulatedOutage(outage bool) int {
	c.simulatedOutage.Store(outage)
	if outage {
		log.Println("[controller] SIMULATED UPSTREAM OUTAGE ENABLED — buffering envelopes to SQLite")
		return 0
	}
	log.Println("[controller] UPSTREAM LINK RESTORED — replaying queued envelopes from SQLite")
	return c.FlushBuffer()
}

func (c *ThinController) IsSimulatedOutage() bool {
	return c.simulatedOutage.Load()
}

func (c *ThinController) GetPolicies() map[string]PolicyRule {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]PolicyRule, len(c.policies))
	for k, v := range c.policies {
		targetsCopy := make([]string, len(v.Targets))
		copy(targetsCopy, v.Targets)
		out[k] = PolicyRule{
			Protocol: v.Protocol,
			Priority: v.Priority,
			Targets:  targetsCopy,
		}
	}
	return out
}

func (c *ThinController) UpdatePolicy(protocol string, priority envelope.Priority, targets []string) PolicyRule {
	proto := strings.ToUpper(strings.TrimSpace(protocol))
	if priority == "" {
		priority = envelope.PriorityStandard
	}
	if len(targets) == 0 {
		targets = []string{"eway69.online/stream"}
	}
	rule := PolicyRule{
		Protocol: proto,
		Priority: priority,
		Targets:  targets,
	}
	c.mu.Lock()
	c.policies[proto] = rule
	c.mu.Unlock()
	log.Printf("[controller] policy updated for %s -> priority=%s targets=%v", proto, priority, targets)
	return rule
}

func (c *ThinController) resolvePolicy(protocol string) (envelope.Priority, []string) {
	proto := strings.ToUpper(strings.TrimSpace(protocol))
	c.mu.RLock()
	rule, ok := c.policies[proto]
	c.mu.RUnlock()
	if ok {
		return rule.Priority, rule.Targets
	}
	return envelope.PriorityStandard, []string{"eway69.online/stream"}
}

func (c *ThinController) recordRecent(env envelope.Envelope) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.recent) >= c.maxRing {
		c.recent = append(c.recent[1:], env)
	} else {
		c.recent = append(c.recent, env)
	}
}

func (c *ThinController) SnapshotRecent(protocolFilter string, limit int) []envelope.Envelope {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if limit <= 0 || limit > c.maxRing {
		limit = 20
	}
	filter := strings.ToUpper(strings.TrimSpace(protocolFilter))
	out := make([]envelope.Envelope, 0, limit)
	for i := len(c.recent) - 1; i >= 0 && len(out) < limit; i-- {
		env := c.recent[i]
		if filter == "" || filter == "ALL" || strings.ToUpper(env.Protocol) == filter {
			out = append(out, env)
		}
	}
	return out
}

func (c *ThinController) Ingest(frame envelope.RawFrame) (envelope.Envelope, error) {
	if !c.allowedTokens[frame.DeviceToken] {
		c.rejectedCount.Add(1)
		return envelope.Envelope{}, fmt.Errorf("zero-trust rejection: invalid device token")
	}

	proto := strings.ToUpper(strings.TrimSpace(frame.Protocol))
	if proto == "" {
		proto = "UNKNOWN"
	}
	priority, targets := c.resolvePolicy(proto)

	ts := frame.ReceivedAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	env := envelope.Envelope{
		EnvelopeID:    generateEnvelopeID(),
		SiloOrigin:    frame.SiloOrigin,
		Protocol:      proto,
		Priority:      priority,
		TimestampUTC:  ts.Format(time.RFC3339Nano),
		Normalized:    frame.Data,
		RoutedTargets: targets,
		Status:        "OK",
	}

	if c.simulatedOutage.Load() {
		env.Status = "BUFFERED"
		if err := c.buf.Enqueue(env); err != nil {
			return env, fmt.Errorf("sqlite enqueue failed: %w", err)
		}
		c.recordRecent(env)
		return env, nil
	}

	if err := c.hub.Dispatch(env); err != nil {
		env.Status = "BUFFERED"
		if bufErr := c.buf.Enqueue(env); bufErr != nil {
			return env, fmt.Errorf("dispatch failed (%v) and sqlite enqueue failed (%w)", err, bufErr)
		}
		c.recordRecent(env)
		return env, nil
	}

	c.processedCount.Add(1)
	c.recordRecent(env)
	return env, nil
}

func (c *ThinController) FlushBuffer() int {
	if c.simulatedOutage.Load() {
		return 0
	}
	totalReplayed := 0
	for {
		batch, err := c.buf.DrainBatch(25)
		if err != nil || len(batch) == 0 {
			break
		}
		for i, env := range batch {
			env.Status = "REPLAYED_OK"
			if err := c.hub.Dispatch(env); err != nil {
				// Re-queue remaining envelopes if upstream fails mid-replay
				for _, rem := range batch[i:] {
					_ = c.buf.Enqueue(rem)
				}
				return totalReplayed
			}
			c.processedCount.Add(1)
			c.replayedCount.Add(1)
			c.recordRecent(env)
			totalReplayed++
		}
	}
	return totalReplayed
}

func (c *ThinController) Stats() map[string]any {
	return map[string]any{
		"processed_envelopes": c.processedCount.Load(),
		"buffered_queue":      c.buf.Count(),
		"rejected_frames":     c.rejectedCount.Load(),
		"replayed_envelopes":  c.replayedCount.Load(),
		"simulated_outage":    c.simulatedOutage.Load(),
	}
}

func generateEnvelopeID() string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return "ew69-" + hex.EncodeToString(b)
}
