package envelope

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// Priority defines deterministic routing lanes at the edge.
type Priority string

const (
	PrioritySafetyCriticalATS Priority = "SAFETY_CRITICAL_ATS"
	PriorityHigh              Priority = "HIGH"
	PriorityStandard          Priority = "STANDARD"
	PriorityLowPower          Priority = "LOW_POWER"
)

// RawFrame represents heterogeneous ingress data from any southbound adapter.
type RawFrame struct {
	DeviceToken string                 `json:"device_token"`
	SiloOrigin  string                 `json:"silo"`
	Protocol    string                 `json:"protocol"`
	Data        map[string]interface{} `json:"data"`
	ReceivedAt  time.Time              `json:"received_at"`
}

// Envelope is the canonical, protocol-agnostic payload emitted by the Thin Edge Controller.
type Envelope struct {
	EnvelopeID    string                 `json:"envelope_id"`
	SiloOrigin    string                 `json:"silo_origin"`
	Protocol      string                 `json:"protocol"`
	Priority      Priority               `json:"priority"`
	TimestampUTC  string                 `json:"timestamp_utc"`
	Normalized    map[string]interface{} `json:"normalized"`
	RoutedTargets []string               `json:"routed_targets"`
	Status        string                 `json:"status"`
}

// NewID generates a compact unique envelope identifier (e.g., ew69-a1b2c3).
func NewID() string {
	b := make([]byte, 3)
	if _, err := rand.Read(b); err != nil {
		return "ew69-000000"
	}
	return "ew69-" + hex.EncodeToString(b)
}
