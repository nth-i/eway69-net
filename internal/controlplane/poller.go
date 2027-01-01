package controlplane

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
)

type SyncAgent struct {
	controlURL     string
	nodeID         string
	currentVersion string
	stateDir       string
	httpClient     *http.Client
	verifier       *Verifier

	lastETag     string
	activeConfig atomic.Pointer[ManifestPayload]
	onReload     func(*ManifestPayload) error
}

func NewSyncAgent(controlURL, nodeID, currentVersion, stateDir string, client *http.Client, verifier *Verifier, onReload func(*ManifestPayload) error) *SyncAgent {
	return &SyncAgent{
		controlURL:     controlURL,
		nodeID:         nodeID,
		currentVersion: currentVersion,
		stateDir:       stateDir,
		httpClient:     client,
		verifier:       verifier,
		onReload:       onReload,
	}
}

// ActiveConfig returns the current routing & adapter config lock-free for hot data paths.
func (s *SyncAgent) ActiveConfig() *ManifestPayload {
	return s.activeConfig.Load()
}

// LoadCachedBootManifest restores the last verified manifest on offline startup.
func (s *SyncAgent) LoadCachedBootManifest() error {
	cachePath := filepath.Join(s.stateDir, "manifest.cached.json")
	raw, err := os.ReadFile(cachePath)
	if err != nil {
		return err
	}
	payload, err := s.verifier.VerifyAndParse(raw, 0)
	if err != nil {
		return err
	}
	s.activeConfig.Store(payload)
	if s.onReload != nil {
		return s.onReload(payload)
	}
	return nil
}

func (s *SyncAgent) Run(ctx context.Context) {
	_ = s.SyncOnce(ctx)

	interval := 120 * time.Second
	if cfg := s.ActiveConfig(); cfg != nil && cfg.PollInterval > 0 {
		interval = time.Duration(cfg.PollInterval) * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.SyncOnce(ctx); err != nil {
				log.Printf("[controlplane] sync warning (continuing offline/cached): %v", err)
			}
			if cfg := s.ActiveConfig(); cfg != nil && cfg.PollInterval > 0 {
				next := time.Duration(cfg.PollInterval) * time.Second
				if next != interval {
					interval = next
					ticker.Reset(interval)
				}
			}
		}
	}
}

func (s *SyncAgent) SyncOnce(ctx context.Context) error {
	url := fmt.Sprintf("%s/v1/nodes/%s/manifest", s.controlURL, s.nodeID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if s.lastETag != "" {
		req.Header.Set("If-None-Match", s.lastETag)
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified {
		return nil
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("manifest endpoint returned HTTP %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20)) // 2 MB cap
	if err != nil {
		return err
	}

	var curRev uint64
	if cur := s.ActiveConfig(); cur != nil {
		curRev = cur.Revision
	}

	payload, err := s.verifier.VerifyAndParse(raw, curRev)
	if err != nil {
		return err
	}

	// Persist verified manifest for offline boots
	cachePath := filepath.Join(s.stateDir, "manifest.cached.json")
	_ = os.WriteFile(cachePath, raw, 0600)

	if s.onReload != nil {
		if err := s.onReload(payload); err != nil {
			return fmt.Errorf("apply config reload: %w", err)
		}
	}

	s.activeConfig.Store(payload)
	if etag := resp.Header.Get("ETag"); etag != "" {
		s.lastETag = etag
	}
	log.Printf("[controlplane] activated manifest revision %d", payload.Revision)

	// Check for signed binary self-update after applying config
	updated, err := ApplyBinaryUpdate(ctx, s.httpClient, s.currentVersion, payload.RuntimeRelease)
	if err != nil {
		return fmt.Errorf("self-update failed: %w", err)
	}
	if updated {
		log.Printf("[controlplane] binary upgraded to %s; exiting cleanly for systemd restart", payload.RuntimeRelease.Version)
		os.Exit(0)
	}

	return nil
}
