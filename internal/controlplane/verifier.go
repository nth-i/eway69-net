package controlplane

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

type SignedManifest struct {
	ManifestVersion string          `json:"manifest_version"`
	SignatureAlg    string          `json:"signature_alg"`
	KeyID           string          `json:"key_id"`
	Signature       string          `json:"signature"`
	Payload         json.RawMessage `json:"payload"`
}

type ManifestPayload struct {
	Revision       uint64          `json:"revision"`
	IssuedAtUTC    time.Time       `json:"issued_at_utc"`
	ExpiresAtUTC   time.Time       `json:"expires_at_utc"`
	PollInterval   int             `json:"poll_interval_sec"`
	Node           NodeConfig      `json:"node"`
	RuntimeRelease ReleaseConfig   `json:"runtime_release"`
	Adapters       []AdapterConfig `json:"adapters"`
	RoutingRules   []RoutingRule   `json:"routing_rules"`
	BufferPolicy   BufferPolicy    `json:"buffer_policy"`
}

type NodeConfig struct {
	NodeID     string   `json:"node_id"`
	FleetGroup string   `json:"fleet_group"`
	SiloACL    []string `json:"silo_acl"`
}

type ReleaseConfig struct {
	Version     string `json:"version"`
	Arch        string `json:"arch"`
	BinaryURL   string `json:"binary_url"`
	SHA256      string `json:"sha256"`
	AutoUpgrade bool   `json:"auto_upgrade"`
}

type AdapterConfig struct {
	ID         string `json:"id"`
	Protocol   string `json:"protocol"`
	ListenAddr string `json:"listen_addr"`
	Enabled    bool   `json:"enabled"`
	SecretRef  string `json:"secret_ref,omitempty"`
}

type RoutingRule struct {
	MatchSilo       string   `json:"match_silo"`
	Priority        string   `json:"priority"`
	Targets         []string `json:"targets"`
	BufferOnOffline bool     `json:"buffer_on_offline"`
}

type BufferPolicy struct {
	SQLitePath      string `json:"sqlite_path"`
	MaxDiskMB       int    `json:"max_disk_mb"`
	ReplayBatchSize int    `json:"replay_batch_size"`
}

type Verifier struct {
	pubKey ed25519.PublicKey
}

func NewVerifierFromFile(hexKeyPath string) (*Verifier, error) {
	raw, err := os.ReadFile(hexKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read pubkey: %w", err)
	}
	keyBytes, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil || len(keyBytes) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 public key format or length")
	}
	return &Verifier{pubKey: ed25519.PublicKey(keyBytes)}, nil
}

func (v *Verifier) VerifyAndParse(rawManifest []byte, currentRevision uint64) (*ManifestPayload, error) {
	var env SignedManifest
	if err := json.Unmarshal(rawManifest, &env); err != nil {
		return nil, fmt.Errorf("unmarshal envelope: %w", err)
	}
	if env.SignatureAlg != "Ed25519" {
		return nil, fmt.Errorf("unsupported signature_alg: %s", env.SignatureAlg)
	}

	sigBytes, err := base64.StdEncoding.DecodeString(env.Signature)
	if err != nil {
		return nil, fmt.Errorf("decode signature: %w", err)
	}

	// Compact raw JSON bytes to canonical form before verifying signature
	var canonical bytes.Buffer
	if err := json.Compact(&canonical, env.Payload); err != nil {
		return nil, fmt.Errorf("canonicalize payload: %w", err)
	}

	if !ed25519.Verify(v.pubKey, canonical.Bytes(), sigBytes) {
		return nil, errors.New("SECURITY ALERT: Ed25519 manifest signature verification failed")
	}

	var payload ManifestPayload
	if err := json.Unmarshal(canonical.Bytes(), &payload); err != nil {
		return nil, fmt.Errorf("unmarshal payload: %w", err)
	}

	if time.Now().UTC().After(payload.ExpiresAtUTC) {
		return nil, fmt.Errorf("manifest expired at %s", payload.ExpiresAtUTC.Format(time.RFC3339))
	}
	if payload.Revision <= currentRevision {
		return nil, fmt.Errorf("rollback blocked: manifest revision %d <= active %d", payload.Revision, currentRevision)
	}

	return &payload, nil
}
