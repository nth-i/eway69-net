package mcp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/nth-i/eway69-net/internal/controller"
	"github.com/nth-i/eway69-net/internal/envelope"
)

type Server struct {
	ctrl *controller.ThinController
}

func NewServer(ctrl *controller.ThinController) *Server {
	return &Server{ctrl: ctrl}
}

func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/status", s.handleStatus)
	mux.HandleFunc("/api/v1/recent", s.handleRecent)
	mux.HandleFunc("/api/v1/policies", s.handlePolicies)
	mux.HandleFunc("/api/v1/buffer/flush", s.handleFlush)
	mux.HandleFunc("/mcp", s.handleMCP)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	stats := s.ctrl.Stats()
	stats["status"] = "EDGE_ONLINE"
	_ = json.NewEncoder(w).Encode(stats)
}

func (s *Server) handleRecent(w http.ResponseWriter, r *http.Request) {
	proto := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("protocol")))
	limit := 15
	if lStr := r.URL.Query().Get("limit"); lStr != "" {
		if n, err := strconv.Atoi(lStr); err == nil && n > 0 {
			limit = n
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"protocol_filter": proto,
		"items":           s.ctrl.SnapshotRecent(proto, limit),
	})
}

func (s *Server) handlePolicies(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodGet:
		_ = json.NewEncoder(w).Encode(s.ctrl.GetPolicies())
	case http.MethodPut, http.MethodPost:
		var req struct {
			Protocol string   `json:"protocol"`
			Priority string   `json:"priority"`
			Targets  []string `json:"targets"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON policy payload", http.StatusBadRequest)
			return
		}
		proto := strings.ToUpper(strings.TrimSpace(req.Protocol))
		prio := strings.ToUpper(strings.TrimSpace(req.Priority))
		if proto == "" || prio == "" {
			http.Error(w, "protocol and priority are required", http.StatusBadRequest)
			return
		}
		updated := s.ctrl.UpdatePolicy(proto, envelope.Priority(prio), req.Targets)
		_ = json.NewEncoder(w).Encode(updated)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleFlush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	flushed := s.ctrl.FlushBuffer()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"flushed": flushed,
		"stats":   s.ctrl.Stats(),
	})
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "MCP endpoint requires POST JSON-RPC 2.0", http.StatusMethodNotAllowed)
		return
	}
	var req rpcRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeRPCError(w, nil, -32700, "Parse error")
		return
	}

	switch req.Method {
	case "initialize":
		writeRPCResult(w, req.ID, map[string]any{
			"protocolVersion": "2024-11-05",
			"capabilities": map[string]any{
				"tools": map[string]any{"listChanged": false},
			},
			"serverInfo": map[string]any{
				"name":    "eway69-net-edge-mcp",
				"version": "0.4.0",
			},
		})
	case "notifications/initialized":
		w.WriteHeader(http.StatusNoContent)
	case "tools/list":
		writeRPCResult(w, req.ID, map[string]any{
			"tools": toolDefinitions(),
		})
	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			writeRPCError(w, req.ID, -32602, "Invalid params")
			return
		}
		res, err := s.executeTool(params.Name, params.Arguments)
		if err != nil {
			writeRPCError(w, req.ID, -32000, err.Error())
			return
		}
		rawText, _ := json.MarshalIndent(res, "", "  ")
		writeRPCResult(w, req.ID, map[string]any{
			"content": []map[string]any{
				{"type": "text", "text": string(rawText)},
			},
			"structuredContent": res,
		})
	default:
		writeRPCError(w, req.ID, -32601, fmt.Sprintf("Method not found: %s", req.Method))
	}
}

func (s *Server) executeTool(name string, args map[string]any) (any, error) {
	switch name {
	case "get_edge_status":
		stats := s.ctrl.Stats()
		stats["status"] = "EDGE_ONLINE"
		return stats, nil

	case "query_recent_telemetry":
		proto, _ := args["protocol"].(string)
		limit := 10
		if v, ok := args["limit"].(float64); ok && v > 0 {
			limit = int(v)
		}
		items := s.ctrl.SnapshotRecent(strings.ToUpper(strings.TrimSpace(proto)), limit)
		return map[string]any{
			"count": len(items),
			"items": items,
		}, nil

	case "get_routing_policies":
		return s.ctrl.GetPolicies(), nil

	case "update_routing_policy":
		proto, _ := args["protocol"].(string)
		prio, _ := args["priority"].(string)
		proto = strings.ToUpper(strings.TrimSpace(proto))
		prio = strings.ToUpper(strings.TrimSpace(prio))
		if proto == "" || prio == "" {
			return nil, fmt.Errorf("protocol and priority are required")
		}
		var targets []string
		if rawTargets, ok := args["targets"].([]any); ok {
			for _, t := range rawTargets {
				if str, ok := t.(string); ok && strings.TrimSpace(str) != "" {
					targets = append(targets, strings.TrimSpace(str))
				}
			}
		}
		updated := s.ctrl.UpdatePolicy(proto, envelope.Priority(prio), targets)
		return updated, nil

	case "set_upstream_outage_and_flush":
		outage, hasOutage := args["simulate_outage"].(bool)
		if hasOutage {
			s.ctrl.SetSimulatedOutage(outage)
		}
		flushed := 0
		if flush, _ := args["flush_buffer"].(bool); flush {
			flushed = s.ctrl.FlushBuffer()
		}
		return map[string]any{
			"flushed_count": flushed,
			"stats":         s.ctrl.Stats(),
		}, nil

	default:
		return nil, fmt.Errorf("unknown tool: %s", name)
	}
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "get_edge_status",
			"description": "Retrieve live eway69-net edge gateway metrics, SQLite Store-and-Forward queue depth, and outage state.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			"name":        "query_recent_telemetry",
			"description": "Query recent canonical stitched telemetry envelopes from the edge ring buffer, optionally filtered by southbound protocol (MAVLINK, OPCUA, COAP, MQTT).",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"protocol": map[string]any{"type": "string", "description": "Optional protocol filter: MAVLINK, OPCUA, COAP, or MQTT"},
					"limit":    map[string]any{"type": "integer", "description": "Max envelopes to return (default 10, max 50)"},
				},
			},
		},
		{
			"name":        "get_routing_policies",
			"description": "Inspect current deterministic priority lanes and northbound routed targets for each edge protocol.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			"name":        "update_routing_policy",
			"description": "Dynamically update priority lane (SAFETY_CRITICAL_ATS, HIGH, STANDARD, LOW_POWER) and routed targets for a protocol at runtime.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"protocol", "priority"},
				"properties": map[string]any{
					"protocol": map[string]any{"type": "string"},
					"priority": map[string]any{"type": "string"},
					"targets":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
			},
		},
		{
			"name":        "set_upstream_outage_and_flush",
			"description": "Toggle simulated upstream outage mode (buffering frames to SQLite) or trigger immediate Store-and-Forward buffer replay.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"simulate_outage": map[string]any{"type": "boolean"},
					"flush_buffer":    map[string]any{"type": "boolean"},
				},
			},
		},
	}
}

func writeRPCResult(w http.ResponseWriter, id any, result any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func writeRPCError(w http.ResponseWriter, id any, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &rpcError{Code: code, Message: msg},
	})
}
