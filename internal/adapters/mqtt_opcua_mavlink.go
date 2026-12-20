package adapters

import (
	"context"
	"log"
	"math"
	"math/rand"
	"time"

	"github.com/nth-i/eway69-net/internal/envelope"
)

// MultiProtocolSimulator emits realistic MQTT, CoAP, OPC UA, and MAVLink (Drone ATS)
// frames when --simulate is enabled so the gateway and eway69.online can be tested
// without physical PLCs or UAV hardware attached.
type MultiProtocolSimulator struct {
	Interval time.Duration
}

func NewMultiProtocolSimulator(interval time.Duration) *MultiProtocolSimulator {
	return &MultiProtocolSimulator{Interval: interval}
}

func (s *MultiProtocolSimulator) Name() string {
	return "Multi-Protocol Silo Simulator (MQTT / CoAP / OPC UA / MAVLink)"
}

func (s *MultiProtocolSimulator) Start(ctx context.Context, onFrame FrameHandler) error {
	log.Printf("[adapter] %s started (every %s)", s.Name(), s.Interval)
	ticker := time.NewTicker(s.Interval)
	defer ticker.Stop()

	step := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			step++
			onFrame(s.nextFrame(step))
		}
	}
}

func (s *MultiProtocolSimulator) nextFrame(step int) envelope.RawFrame {
	now := time.Now().UTC()
	switch step % 4 {
	case 0:
		return envelope.RawFrame{
			DeviceToken: "ew69-dev-token",
			SiloOrigin:  "mqtt://factory-edge-04",
			Protocol:    "MQTT",
			Data: map[string]interface{}{
				"temp_c":  round1(68.0 + rand.Float64()*1.5),
				"voltage": 24.1,
			},
			ReceivedAt: now,
		}
	case 1:
		return envelope.RawFrame{
			DeviceToken: "ew69-dev-token",
			SiloOrigin:  "coap://field-gateway-02",
			Protocol:    "COAP",
			Data: map[string]interface{}{
				"moisture_pct": round1(31.5 + rand.Float64()*1.2),
				"battery_v":    3.6,
			},
			ReceivedAt: now,
		}
	case 2:
		return envelope.RawFrame{
			DeviceToken: "ew69-plc-edge-01",
			SiloOrigin:  "opcua://plant-plc-01",
			Protocol:    "OPCUA",
			Data: map[string]interface{}{
				"pressure_bar": round1(183.5 + rand.Float64()*2.0),
				"state":        "NOMINAL",
			},
			ReceivedAt: now,
		}
	default:
		return envelope.RawFrame{
			DeviceToken: "ew69-uav-ats-key",
			SiloOrigin:  "mavlink://u-space-corridor-north",
			Protocol:    "MAVLINK",
			Data: map[string]interface{}{
				"sys_id": 14,
				"lat":    round4(59.4370 + rand.Float64()*0.002),
				"lon":    round4(24.7536 + rand.Float64()*0.002),
				"agl_m":  round1(118.0 + rand.Float64()*2.5),
			},
			ReceivedAt: now,
		}
	}
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
func round4(v float64) float64 { return math.Round(v*10000) / 10000 }
