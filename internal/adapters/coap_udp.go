package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/nth-i/eway69-net/internal/envelope"
)

// CoAPUDPAdapter listens on a local UDP socket (default :5683) for constrained edge payloads.
type CoAPUDPAdapter struct {
	Addr string
}

func NewCoAPUDPAdapter(addr string) *CoAPUDPAdapter {
	return &CoAPUDPAdapter{Addr: addr}
}

func (a *CoAPUDPAdapter) Name() string {
	return "CoAP/UDP (" + a.Addr + ")"
}

func (a *CoAPUDPAdapter) Start(ctx context.Context, onFrame FrameHandler) error {
	udpAddr, err := net.ResolveUDPAddr("udp", a.Addr)
	if err != nil {
		return fmt.Errorf("resolve udp addr: %w", err)
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("listen udp %s: %w", a.Addr, err)
	}

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	log.Printf("[adapter] %s listening", a.Name())
	buf := make([]byte, 4096)
	for {
		n, remote, err := conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				continue
			}
		}

		var frame envelope.RawFrame
		if err := json.Unmarshal(buf[:n], &frame); err != nil {
			log.Printf("[adapter:coap] malformed packet from %s: %v", remote, err)
			continue
		}
		if frame.Protocol == "" {
			frame.Protocol = "COAP"
		}
		if frame.SiloOrigin == "" {
			frame.SiloOrigin = "coap://" + remote.IP.String()
		}
		frame.ReceivedAt = time.Now().UTC()
		onFrame(frame)
	}
}
