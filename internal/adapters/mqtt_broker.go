package adapters

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"time"

	"github.com/nth-i/eway69-net/internal/envelope"
)

// MQTTBrokerAdapter provides an embedded, zero-dependency MQTT v3.1.1 TCP broker
// (default :1883) that ingests PUBLISH frames directly into the ThinController.
type MQTTBrokerAdapter struct {
	Addr         string
	DefaultToken string
}

func NewMQTTBrokerAdapter(addr string) *MQTTBrokerAdapter {
	return &MQTTBrokerAdapter{
		Addr:         addr,
		DefaultToken: "ew69-dev-token",
	}
}

func (a *MQTTBrokerAdapter) Name() string {
	return "MQTT/TCP (" + a.Addr + ")"
}

func (a *MQTTBrokerAdapter) Start(ctx context.Context, onFrame FrameHandler) error {
	ln, err := net.Listen("tcp", a.Addr)
	if err != nil {
		return fmt.Errorf("listen mqtt %s: %w", a.Addr, err)
	}

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	log.Printf("[adapter] %s embedded broker listening", a.Name())
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				continue
			}
		}
		go a.handleClient(conn, onFrame)
	}
}

func (a *MQTTBrokerAdapter) handleClient(conn net.Conn, onFrame FrameHandler) {
	defer conn.Close()
	reader := bufio.NewReader(conn)

	for {
		headerByte, err := reader.ReadByte()
		if err != nil {
			return
		}
		pktType := headerByte >> 4
		flags := headerByte & 0x0F

		remLen, err := readMQTTVarInt(reader)
		if err != nil {
			return
		}
		body := make([]byte, remLen)
		if remLen > 0 {
			if _, err := io.ReadFull(reader, body); err != nil {
				return
			}
		}

		switch pktType {
		case 1: // CONNECT -> reply CONNACK (0x20, 0x02, 0x00, 0x00)
			_, _ = conn.Write([]byte{0x20, 0x02, 0x00, 0x00})

		case 3: // PUBLISH
			if len(body) < 2 {
				continue
			}
			topicLen := int(binary.BigEndian.Uint16(body[0:2]))
			if len(body) < 2+topicLen {
				continue
			}
			topic := string(body[2 : 2+topicLen])
			pos := 2 + topicLen

			qos := (flags >> 1) & 0x03
			if qos > 0 {
				if len(body) < pos+2 {
					continue
				}
				pktID := body[pos : pos+2]
				pos += 2
				if qos == 1 {
					// PUBACK
					_, _ = conn.Write([]byte{0x40, 0x02, pktID[0], pktID[1]})
				}
			}

			payloadBytes := body[pos:]
			data := map[string]interface{}{
				"topic": topic,
				"qos":   qos,
			}
			var parsed map[string]interface{}
			if err := json.Unmarshal(payloadBytes, &parsed); err == nil {
				for k, v := range parsed {
					data[k] = v
				}
			} else {
				data["raw_payload"] = string(payloadBytes)
			}

			onFrame(envelope.RawFrame{
				DeviceToken: a.DefaultToken,
				SiloOrigin:  "mqtt://" + strings.TrimPrefix(topic, "/"),
				Protocol:    "MQTT",
				Data:        data,
				ReceivedAt:  time.Now().UTC(),
			})

		case 8: // SUBSCRIBE -> reply SUBACK
			if len(body) >= 2 {
				_, _ = conn.Write([]byte{0x90, 0x03, body[0], body[1], 0x00})
			}

		case 12: // PINGREQ -> reply PINGRESP
			_, _ = conn.Write([]byte{0xD0, 0x00})

		case 14: // DISCONNECT
			return
		}
	}
}

func readMQTTVarInt(r *bufio.Reader) (int, error) {
	multiplier := 1
	value := 0
	for {
		encodedByte, err := r.ReadByte()
		if err != nil {
			return 0, err
		}
		value += int(encodedByte&127) * multiplier
		if (encodedByte & 128) == 0 {
			break
		}
		multiplier *= 128
		if multiplier > 128*128*128 {
			return 0, fmt.Errorf("malformed remaining length")
		}
	}
	return value, nil
}
