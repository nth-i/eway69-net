package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
)

func ApplyBinaryUpdate(ctx context.Context, client *http.Client, currentVer string, rel ReleaseConfig) (bool, error) {
	if !rel.AutoUpgrade || rel.Version == "" || rel.Version == currentVer {
		return false, nil
	}

	expectedArch := fmt.Sprintf("%s-%s", runtime.GOOS, runtime.GOARCH)
	if rel.Arch != "" && rel.Arch != expectedArch {
		return false, fmt.Errorf("release arch %s mismatches host %s", rel.Arch, expectedArch)
	}

	execPath, err := os.Executable()
	if err != nil {
		return false, fmt.Errorf("resolve executable path: %w", err)
	}
	execPath, err = filepath.EvalSymlinks(execPath)
	if err != nil {
		return false, fmt.Errorf("eval symlinks: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rel.BinaryURL, nil)
	if err != nil {
		return false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("download binary: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("binary download HTTP %d", resp.StatusCode)
	}

	// Stage temporary file in the same directory so os.Rename is an atomic filesystem move
	tmpFile, err := os.CreateTemp(filepath.Dir(execPath), ".eway69-update-*")
	if err != nil {
		return false, fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath)

	hasher := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmpFile, hasher), resp.Body); err != nil {
		tmpFile.Close()
		return false, fmt.Errorf("stream binary: %w", err)
	}
	tmpFile.Close()

	actualHash := hex.EncodeToString(hasher.Sum(nil))
	if actualHash != rel.SHA256 {
		return false, fmt.Errorf("SHA256 mismatch: got %s, want %s", actualHash, rel.SHA256)
	}

	if err := os.Chmod(tmpPath, 0755); err != nil {
		return false, fmt.Errorf("chmod binary: %w", err)
	}
	if err := os.Rename(tmpPath, execPath); err != nil {
		return false, fmt.Errorf("atomic rename failed: %w", err)
	}

	return true, nil
}
