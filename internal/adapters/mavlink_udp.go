package adapters

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"time"

	"github.com/nth-i/eway69-net/internal/envelope"
)

// MAVLinkUDPAdapter listens on a local UDP socket (default :14550) for binary MAVLink v1/v2 or JSON-over-UDP frames.
type MAVLinkUDPAdapter struct {
	Addr         string
	DefaultToken string
}

func NewMAVLinkUDPAdapter(addr string) *MAVLinkUDPAdapter {
	return &MAVLinkUDPAdapter{
		Addr:         addr,
		DefaultToken: "ew69-mavlink-edge-token",
	}
}

func (a *MAVLinkUDPAdapter) Name() string {
	return "MAVLink/UDP (" + a.Addr + ")"
}

func (a *MAVLinkUDPAdapter) Start(ctx context.Context, onFrame FrameHandler) error {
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
		if n == 0 {
			continue
		}

		pkt := buf[:n]
		frame, ok := a.parsePacket(pkt, remote)
		if !ok {
			log.Printf("[adapter:mavlink] unrecognized packet (%d bytes) from %s", n, remote)
			continue
		}
		onFrame(frame)
	}
}

func (a *MAVLinkUDPAdapter) parsePacket(pkt []byte, remote *net.UDPAddr) (envelope.RawFrame, bool) {
	now := time.Now().UTC()

	// 1. Binary MAVLink v2 (STX = 0xFD, min 12 bytes) or v1 (STX = 0xFE, min 8 bytes)
	if pkt[0] == 0xFD && len(pkt) >= 12 {
		payloadLen := int(pkt[1])
		seq := pkt[4]
		sysID := pkt[5]
		compID := pkt[6]
		msgID := uint32(pkt[7]) | (uint32(pkt[8]) << 8) | (uint32(pkt[9]) << 16)

		var payload []byte
		if len(pkt) >= 10+payloadLen {
			payload = pkt[10 : 10+payloadLen]
		}
		return a.buildBinaryFrame(2, sysID, compID, seq, msgID, payload, remote, now), true
	}

	if pkt[0] == 0xFE && len(pkt) >= 8 {
		payloadLen := int(pkt[1])
		seq := pkt[2]
		sysID := pkt[3]
		compID := pkt[4]
		msgID := uint32(pkt[5])

		var payload []byte
		if len(pkt) >= 6+payloadLen {
			payload = pkt[6 : 6+payloadLen]
		}
		return a.buildBinaryFrame(1, sysID, compID, seq, msgID, payload, remote, now), true
	}

	// 2. Fallback: JSON-over-UDP RawFrame
	var frame envelope.RawFrame
	if err := json.Unmarshal(pkt, &frame); err == nil && (len(frame.Data) > 0 || frame.SiloOrigin != "") {
		if frame.Protocol == "" {
			frame.Protocol = "MAVLINK"
		}
		if frame.SiloOrigin == "" {
			frame.SiloOrigin = "mavlink://" + remote.IP.String()
		}
		if frame.DeviceToken == "" {
			frame.DeviceToken = a.DefaultToken
		}
		frame.ReceivedAt = now
		return frame, true
	}

	return envelope.RawFrame{}, false
}

func (a *MAVLinkUDPAdapter) buildBinaryFrame(
	version int,
	sysID, compID, seq uint8,
	msgID uint32,
	payload []byte,
	remote *net.UDPAddr,
	now time.Time,
) envelope.RawFrame {
	data := map[string]interface{}{
		"mavlink_version": version,
		"sys_id":          sysID,
		"comp_id":         compID,
		"seq":             seq,
		"msg_id":          msgID,
		"source_addr":     remote.String(),
	}

	switch msgID {
	case 0: // HEARTBEAT
		data["msg_name"] = "HEARTBEAT"
		if len(payload) >= 9 {
			data["custom_mode"] = binary.LittleEndian.Uint32(payload[0:4])
			data["mav_type"] = payload[4]
			data["autopilot"] = payload[5]
			data["base_mode"] = payload[6]
			data["system_status"] = payload[7]
		}
	case 33: // GLOBAL_POSITION_INT
		data["msg_name"] = "GLOBAL_POSITION_INT"
		if len(payload) >= 28 {
			latE7 := int32(binary.LittleEndian.Uint32(payload[4:8]))
			lonE7 := int32(binary.LittleEndian.Uint32(payload[8:12]))
			altMM := int32(binary.LittleEndian.Uint32(payload[12:16]))
			relAltMM := int32(binary.LittleEndian.Uint32(payload[16:20]))
			hdgCDeg := binary.LittleEndian.Uint16(payload[26:28])

			data["lat"] = math.Round((float64(latE7)/1e7)*1e6) / 1e6
			data["lon"] = math.Round((float64(lonE7)/1e7)*1e6) / 1e6
			data["alt_msl_m"] = math.Round((float64(altMM)/1000.0)*100) / 100
			data["agl_m"] = math.Round((float64(relAltMM)/1000.0)*100) / 100
			data["heading_deg"] = math.Round((float64(hdgCDeg)/100.0)*10) / 10
		}
	default:
		data["msg_name"] = fmt.Sprintf("MAV_MSG_%d", msgID)
		data["payload_bytes"] = len(payload)
	}

	return envelope.RawFrame{
		DeviceToken: a.DefaultToken,
		SiloOrigin:  fmt.Sprintf("mavlink://uav-sys-%d", sysID),
		Protocol:    "MAVLINK",
		Data:        data,
		ReceivedAt:  now,
	}
}
