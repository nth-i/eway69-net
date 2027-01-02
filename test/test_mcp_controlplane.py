import json
import urllib.request

BASE = "http://localhost:8069"


def mcp_call(method, params=None, req_id=1):
    payload = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        payload["params"] = params
    req = urllib.request.Request(
        BASE + "/mcp",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


if __name__ == "__main__":
    print("1) MCP initialize:")
    print(json.dumps(mcp_call("initialize", {}, 1), indent=2))

    print("\n2) MCP tools/list:")
    tools_resp = mcp_call("tools/list", {}, 2)
    for t in tools_resp["result"]["tools"]:
        print(f"   - {t['name']}: {t['description']}")

    print("\n3) MCP tools/call -> get_edge_status:")
    print(mcp_call("tools/call", {"name": "get_edge_status", "arguments": {}}, 3)["result"]["content"][0]["text"])

    print("\n4) MCP tools/call -> query_recent_telemetry (MAVLINK):")
    print(mcp_call("tools/call", {"name": "query_recent_telemetry", "arguments": {"protocol": "MAVLINK", "limit": 3}}, 4)["result"]["content"][0]["text"])

    print("\n5) MCP tools/call -> update_routing_policy (elevate MQTT -> HIGH):")
    print(mcp_call("tools/call", {
        "name": "update_routing_policy",
        "arguments": {
            "protocol": "MQTT",
            "priority": "HIGH",
            "targets": ["eway69.online/stream", "webhook://erp-priority-lane"]
        }
    }, 5)["result"]["content"][0]["text"])

    print("\n6) MCP tools/call -> restore MQTT -> STANDARD:")
    print(mcp_call("tools/call", {
        "name": "update_routing_policy",
        "arguments": {
            "protocol": "MQTT",
            "priority": "STANDARD",
            "targets": ["eway69.online/stream", "webhook://erp-silo"]
        }
    }, 6)["result"]["content"][0]["text"])
