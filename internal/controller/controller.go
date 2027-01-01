package controller

import (
	"errors"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nth-i/eway69-net/internal/buffer"
	"github.com/nth-i/eway69-net/internal/envelope"
)

// Dispatcher defines how normalized envelopes are delivered northbound.
type Dispatcher interface {
	Dispatch(env envelope.Envelope) error
}

// ThinController sits between southbound adapters and northbound egress.
// It enforces zero-trust device identity, assigns deterministic priority lanes,
// normalizes silo payloads, and manages Store-and-Forward resilience.
type ThinController struct {
	allowedTokens   map[string]bool
	buf             *buffer.SQLiteBuffer
	dispatcher      Dispatcher
	processed       atomic.Uint64
	rejected        atomic.Uint64
	replayed        atomic.Uint64
	simulateOutage  atomic.Bool
}

func NewThinController(buf *buffer.SQLiteBuffer, dispatcher Dispatcher) *ThinController {
	return &ThinController{
		allowedTokens: map[string]bool{
			"ew69-dev-token":           true,
			"ew69-uav-ats-key":         true,
			"ew69-plc-edge-01":         true,
			"ew69-mavlink-edge-token":  true,
		},
		buf:        buf,
		dispatcher: dispatcher,
	}
}

// SetSimulateOutage toggles simulated upstream link loss for Store-and-Forward testing.
func (c *ThinController) SetSimulateOutage(outage bool) {
	c.simulateOutage.Store(outage)
	if !outage {
		c.FlushBuffer()
	}
}

// IsOutageSimulated reports whether upstream delivery is currently paused.
func (c *ThinController) IsOutageSimulated() bool {
	return c.simulateOutage.Load()
}

// Ingest validates, normalizes, and routes a raw southbound frame.
func (c *ThinController) Ingest(frame envelope.RawFrame) (envelope.Envelope, error) {
	if !c.allowedTokens[frame.DeviceToken] {
		c.rejected.Add(1)
		return envelope.Envelope{}, errors.New("zero-trust rejection: invalid device token")
	}

	proto := strings.ToUpper(strings.TrimSpace(frame.Protocol))
	if proto == "" {
		proto = "UNKNOWN"
	}

	priority, targets := c.resolvePolicy(proto)
	env := envelope.Envelope{
		EnvelopeID:    envelope.NewID(),
		SiloOrigin:    frame.SiloOrigin,
		Protocol:      proto,
		Priority:      priority,
		TimestampUTC:  time.Now().UTC().Format(time.RFC3339Nano),
		Normalized:    frame.Data,
		RoutedTargets: targets,
		Status:        "OK",
	}

	// During a simulated or real upstream outage, persist immediately to SQLite
	if c.simulateOutage.Load() {
		env.Status = "BUFFERED"
		if bufErr := c.buf.Enqueue(env); bufErr != nil {
			log.Printf("[controller] buffer enqueue failed: %v", bufErr)
		}
		return env, nil
	}

	// First replay any previously buffered frames so ordering is preserved
	c.FlushBuffer()

	if err := c.dispatcher.Dispatch(env); err != nil {
		env.Status = "BUFFERED"
		if bufErr := c.buf.Enqueue(env); bufErr != nil {
			log.Printf("[controller] buffer enqueue failed: %v", bufErr)
		}
		return env, nil
	}

	c.processed.Add(1)
	return env, nil
}

// FlushBuffer replays all buffered envelopes when upstream endpoints recover.
func (c *ThinController) FlushBuffer() int {
	totalReplayed := 0
	for c.buf.Count() > 0 {
		batch, err := c.buf.DrainBatch(25)
		if err != nil || len(batch) == 0 {
			break
		}
		for i, env := range batch {
			env.Status = "REPLAYED_OK"
			if err := c.dispatcher.Dispatch(env); err != nil {
				for _, rem := range batch[i:] {
					_ = c.buf.Enqueue(rem)
				}
				return totalReplayed
			}
			c.processed.Add(1)
			c.replayed.Add(1)
			totalReplayed++
		}
	}
	return totalReplayed
}

func (c *ThinController) resolvePolicy(proto string) (envelope.Priority, []string) {
	switch proto {
	case "MAVLINK":
		return envelope.PrioritySafetyCriticalATS, []string{"eway69.online/live-airspace", "ats://corridor-monitor"}
	case "OPCUA":
		return envelope.PriorityHigh, []string{"eway69.online/stream", "grpc://mes-analytics"}
	case "COAP":
		return envelope.PriorityLowPower, []string{"eway69.online/stream", "mqtt://field-cloud"}
	default:
		return envelope.PriorityStandard, []string{"eway69.online/stream", "webhook://erp-silo"}
	}
}

func (c *ThinController) Stats() map[string]interface{} {
	return map[string]interface{}{
		"processed_envelopes": c.processed.Load(),
		"rejected_frames":     c.rejected.Load(),
		"replayed_envelopes":  c.replayed.Load(),
		"buffered_queue":      c.buf.Count(),
		"upstream_outage":     c.simulateOutage.Load(),
	}
}
