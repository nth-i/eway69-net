package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

type SignedManifest struct {
	Schema          string          `json:"$schema,omitempty"`
	ManifestVersion string          `json:"manifest_version"`
	SignatureAlg    string          `json:"signature_alg"`
	KeyID           string          `json:"key_id"`
	Signature       string          `json:"signature"`
	Payload         json.RawMessage `json:"payload"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: manifest-signer <keygen|sign> [flags]")
		os.Exit(1)
	}

	switch os.Args[1] {
	case "keygen":
		runKeygen(os.Args[2:])
	case "sign":
		runSign(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q (expected keygen or sign)\n", os.Args[1])
		os.Exit(1)
	}
}

func runKeygen(args []string) {
	fs := flag.NewFlagSet("keygen", flag.ExitOnError)
	privOut := fs.String("priv", "root_ed25519.priv", "output path for hex-encoded private seed")
	pubOut := fs.String("pub", "root_ed25519.pub", "output path for hex-encoded public key")
	_ = fs.Parse(args)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		fatal("generate keypair: %v", err)
	}

	// Store 32-byte seed as hex for clean env-var or CI secret storage
	seedHex := hex.EncodeToString(priv.Seed()) + "\n"
	pubHex := hex.EncodeToString(pub) + "\n"

	if err := os.WriteFile(*privOut, []byte(seedHex), 0600); err != nil {
		fatal("write private key: %v", err)
	}
	if err := os.WriteFile(*pubOut, []byte(pubHex), 0644); err != nil {
		fatal("write public key: %v", err)
	}

	fmt.Printf("Generated Ed25519 keypair:\n  Private seed (keep secret): %s\n  Public key (embed in node): %s\n  Public hex: %s", *privOut, *pubOut, pubHex)
}

func runSign(args []string) {
	fs := flag.NewFlagSet("sign", flag.ExitOnError)
	payloadPath := fs.String("payload", "", "path to raw payload.json file (required)")
	privPath := fs.String("priv", "", "path to hex-encoded private key file (or set EWAY69_SIGNING_KEY)")
	keyID := fs.String("key-id", "eway69-prod-root-2026", "key identifier embedded in manifest")
	binPath := fs.String("binary", "", "optional path to release binary to inject fresh sha256 into payload")
	outPath := fs.String("out", "manifest.json", "output path for signed manifest")
	_ = fs.Parse(args)

	if *payloadPath == "" {
		fatal("--payload is required")
	}

	privKey, err := loadPrivateKey(*privPath)
	if err != nil {
		fatal("load private key: %v", err)
	}

	rawPayload, err := os.ReadFile(*payloadPath)
	if err != nil {
		fatal("read payload: %v", err)
	}

	// Optional: automatically stamp runtime_release.sha256 from compiled binary
	if *binPath != "" {
		rawPayload, err = injectBinarySHA256(rawPayload, *binPath)
		if err != nil {
			fatal("inject binary sha256: %v", err)
		}
	}

	// Compact JSON bytes identically to verifier.go before signing
	var canonical bytes.Buffer
	if err := json.Compact(&canonical, rawPayload); err != nil {
		fatal("invalid JSON in payload: %v", err)
	}

	sig := ed25519.Sign(privKey, canonical.Bytes())

	// Format payload cleanly inside the final envelope while preserving exact key order
	var prettyPayload bytes.Buffer
	_ = json.Indent(&prettyPayload, canonical.Bytes(), "  ", "  ")

	envelope := SignedManifest{
		Schema:          "https://eway69.net",
		ManifestVersion: "1.0",
		SignatureAlg:    "Ed25519",
		KeyID:           *keyID,
		Signature:       base64.StdEncoding.EncodeToString(sig),
		Payload:         json.RawMessage(prettyPayload.Bytes()),
	}

	signedBytes, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		fatal("marshal signed manifest: %v", err)
	}
	signedBytes = append(signedBytes, '\n')

	if err := os.WriteFile(*outPath, signedBytes, 0644); err != nil {
		fatal("write output manifest: %v", err)
	}

	fmt.Printf("Signed manifest written to %s (key_id=%s, bytes=%d)\n", *outPath, *keyID, len(canonical.Bytes()))
}

func loadPrivateKey(path string) (ed25519.PrivateKey, error) {
	var rawHex string
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		rawHex = string(b)
	} else {
		rawHex = os.Getenv("EWAY69_SIGNING_KEY")
	}

	seed, err := hex.DecodeString(strings.TrimSpace(rawHex))
	if err != nil {
		return nil, fmt.Errorf("decode hex seed: %w", err)
	}
	switch len(seed) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(seed), nil
	case ed25519.PrivateKeySize:
		return ed25519.PrivateKey(seed), nil
	default:
		return nil, fmt.Errorf("invalid key length %d (expected 32-byte seed or 64-byte private key)", len(seed))
	}
}

func injectBinarySHA256(rawPayload []byte, binPath string) ([]byte, error) {
	f, err := os.Open(binPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	digest := hex.EncodeToString(h.Sum(nil))

	var doc map[string]any
	if err := json.Unmarshal(rawPayload, &doc); err != nil {
		return nil, err
	}
	if rel, ok := doc["runtime_release"].(map[string]any); ok {
		rel["sha256"] = digest
	}
	return json.Marshal(doc)
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	os.Exit(1)
}
