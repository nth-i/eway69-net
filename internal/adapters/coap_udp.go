package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/nth-i/eway69-net/internal/envelope"
)

// CoAPUDPAdapter listens on UDP (default :5683) for both RFC 7252 binary CoAP
// datagrams and JSON-over-UDP payloads from constrained field gateways.
type CoAPUDPAdapter struct {
	Addr         string
	DefaultToken string
}

func NewCoAPUDPAdapter(addr string) *CoAPUDPAdapter {
	return &CoAPUDPAdapter{
		Addr:         addr,
		DefaultToken: "ew69-dev-token",
	}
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

	log.Printf("[adapter] %s listening (RFC 7252 binary + JSON)", a.Name())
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

		pkt := buf[:n]
		if n == 0 {
			continue
		}

		// Check for RFC 7252 CoAP binary header: Ver=1 (top 2 bits == 01 -> 0x40..0x7F)
		if n >= 4 && (pkt[0]>>6) == 1 {
			frame, ack, ok := parseCoAPBinary(pkt, remote, a.DefaultToken)
			if ok {
				if len(ack) > 0 {
					_, _ = conn.WriteToUDP(ack, remote)
				}
				onFrame(frame)
				continue
			}
		}

		// Fallback: JSON-over-UDP payload
		var frame envelope.RawFrame
		if err := json.Unmarshal(pkt, &frame); err != nil {
			log.Printf("[adapter:coap] malformed packet from %s: %v", remote, err)
			continue
		}
		if frame.DeviceToken == "" {
			frame.DeviceToken = a.DefaultToken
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

func parseCoAPBinary(pkt []byte, remote *net.UDPAddr, defaultToken string) (envelope.RawFrame, []byte, bool) {
	msgType := (pkt[0] >> 4) & 0x03 // 0=CON, 1=NON, 2=ACK, 3=RST
	tkl := int(pkt[0] & 0x0F)
	code := pkt[1]
	msgID := pkt[2:4]

	if len(pkt) < 4+tkl {
		return envelope.RawFrame{}, nil, false
	}
	token := pkt[4 : 4+tkl]
	pos := 4 + tkl

	var uriPaths []string
	optNum := 0
	for pos < len(pkt) {
		if pkt[pos] == 0xFF {
			pos++
			break
		}
		delta := int(pkt[pos] >> 4)
		optLen := int(pkt[pos] & 0x0F)
		pos++

		if delta == 13 {
			if pos >= len(pkt) {
				return envelope.RawFrame{}, nil, false
			}
			delta = int(pkt[pos]) + 13
			pos++
		} else if delta == 14 {
			if pos+1 >= len(pkt) {
				return envelope.RawFrame{}, nil, false
			}
			delta = int(pkt[pos])<<8 | int(pkt[pos+1]) + 269
			pos += 2
		}

		if optLen == 13 {
			if pos >= len(pkt) {
				return envelope.RawFrame{}, nil, false
			}
			optLen = int(pkt[pos]) + 13
			pos++
		} else if optLen == 14 {
			if pos+1 >= len(pkt) {
				return envelope.RawFrame{}, nil, false
			}
			optLen = int(pkt[pos])<<8 | int(pkt[pos+1]) + 269
			pos += 2
		}

		if pos+optLen > len(pkt) {
			return envelope.RawFrame{}, nil, false
		}
		optNum += delta
		if optNum == 11 { // Uri-Path
			uriPaths = append(uriPaths, string(pkt[pos:pos+optLen]))
		}
		pos += optLen
	}

	data := map[string]interface{}{
		"coap_code": fmt.Sprintf("%d.%02d", code>>5, code&0x1F),
		"uri_path":  "/" + strings.Join(uriPaths, "/"),
	}
	if pos < len(pkt) {
		rawPayload := pkt[pos:]
		var parsed map[string]interface{}
		if err := json.Unmarshal(rawPayload, &parsed); err == nil {
			for k, v := range parsed {
				data[k] = v
			}
		} else {
			data["raw_text"] = string(rawPayload)
		}
	}

	silo := "coap://" + remote.IP.String()
	if len(uriPaths) > 0 {
		silo = "coap://" + strings.Join(uriPaths, "/")
	}

	// Build CoAP 2.04 Changed ACK if CON (Confirmable)
	var ack []byte
	if msgType == 0 {
		ack = make([]byte, 4+tkl)
		ack[0] = (1 << 6) | (2 << 4) | byte(tkl) // Ver=1, Type=ACK(2), TKL
		ack[1] = 0x44                            // 2.04 Changed
		ack[2] = msgID[0]
		ack[3] = msgID[1]
		copy(ack[4:], token)
	}

	return envelope.RawFrame{
		DeviceToken: defaultToken,
		SiloOrigin:  silo,
		Protocol:    "COAP",
		Data:        data,
		ReceivedAt:  time.Now().UTC(),
	}, ack, true
}
