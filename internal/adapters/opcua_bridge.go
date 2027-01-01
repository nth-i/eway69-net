package adapters

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/nth-i/eway69-net/internal/envelope"
)

// OPCUABridgeAdapter listens on TCP (default :4840) for industrial PLC node
// subscriptions and structured JSON/NDJSON OPC UA telemetry frames.
type OPCUABridgeAdapter struct {
	Addr         string
	DefaultToken string
}

func NewOPCUABridgeAdapter(addr string) *OPCUABridgeAdapter {
	return &OPCUABridgeAdapter{
		Addr:         addr,
		DefaultToken: "ew69-plc-edge-01",
	}
}

func (a *OPCUABridgeAdapter) Name() string {
	return "OPC-UA/TCP (" + a.Addr + ")"
}

func (a *OPCUABridgeAdapter) Start(ctx context.Context, onFrame FrameHandler) error {
	ln, err := net.Listen("tcp", a.Addr)
	if err != nil {
		return fmt.Errorf("listen opcua %s: %w", a.Addr, err)
	}

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	log.Printf("[adapter] %s industrial PLC bridge listening", a.Name())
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
		go a.handlePLCConn(conn, onFrame)
	}
}

func (a *OPCUABridgeAdapter) handlePLCConn(conn net.Conn, onFrame FrameHandler) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		var incoming struct {
			DeviceToken string                 `json:"device_token"`
			Silo        string                 `json:"silo"`
			Endpoint    string                 `json:"endpoint"`
			NodeID      string                 `json:"node_id"`
			Data        map[string]interface{} `json:"data"`
		}
		if err := json.Unmarshal([]byte(line), &incoming); err != nil {
			log.Printf("[adapter:opcua] malformed PLC frame from %s: %v", conn.RemoteAddr(), err)
			continue
		}

		token := incoming.DeviceToken
		if token == "" {
			token = a.DefaultToken
		}
		silo := incoming.Silo
		if silo == "" {
			if incoming.Endpoint != "" {
				silo = incoming.Endpoint
			} else {
				silo = "opcua://plant-plc-01"
			}
		}
		if incoming.Data == nil {
			incoming.Data = map[string]interface{}{}
		}
		if incoming.NodeID != "" {
			incoming.Data["node_id"] = incoming.NodeID
		}

		onFrame(envelope.RawFrame{
			DeviceToken: token,
			SiloOrigin:  silo,
			Protocol:    "OPCUA",
			Data:        incoming.Data,
			ReceivedAt:  time.Now().UTC(),
		})
		_, _ = conn.Write([]byte(`{"opcua_status":"GOOD_SUBSCRIBED"}` + "\n"))
	}
}
