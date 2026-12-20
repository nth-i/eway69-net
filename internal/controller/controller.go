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
	allowedTokens map[string]bool
	buf           *buffer.SQLiteBuffer
	dispatcher    Dispatcher
	processed     atomic.Uint64
	rejected      atomic.Uint64
}

func NewThinController(buf *buffer.SQLiteBuffer, dispatcher Dispatcher) *ThinController {
	return &ThinController{
		allowedTokens: map[string]bool{
			"ew69-dev-token":   true,
			"ew69-uav-ats-key": true,
			"ew69-plc-edge-01": true,
		},
		buf:        buf,
		dispatcher: dispatcher,
	}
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

// FlushBuffer replays buffered envelopes when upstream endpoints recover.
func (c *ThinController) FlushBuffer() {
	if c.buf.Count() == 0 {
		return
	}
	batch, err := c.buf.DrainBatch(25)
	if err != nil {
		return
	}
	for _, env := range batch {
		env.Status = "REPLAYED_OK"
		if err := c.dispatcher.Dispatch(env); err != nil {
			_ = c.buf.Enqueue(env)
			break
		}
		c.processed.Add(1)
	}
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
		"buffered_queue":      c.buf.Count(),
	}
}
