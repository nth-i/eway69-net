package adapters

import (
	"context"

	"github.com/nth-i/eway69-net/internal/envelope"
)

// FrameHandler receives normalized raw frames from any southbound protocol adapter.
type FrameHandler func(frame envelope.RawFrame)

// IngressAdapter is the pluggable contract every protocol adapter implements.
type IngressAdapter interface {
	Name() string
	Start(ctx context.Context, onFrame FrameHandler) error
}
