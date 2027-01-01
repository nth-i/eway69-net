import json
import socket
import struct
import time

HOST = "127.0.0.1"


def mavlink_v2_crc(buf: bytes, crc_extra: int) -> int:
    crc = 0xFFFF
    for b in buf + bytes([crc_extra]):
        tmp = b ^ (crc & 0xFF)
        tmp ^= (tmp << 4) & 0xFF
        crc = ((crc >> 8) ^ (tmp << 8) ^ (tmp << 3) ^ (tmp >> 4)) & 0xFFFF
    return crc


def send_mavlink_v2(sock: socket.socket, seq: int, alt_m: float):
    # GLOBAL_POSITION_INT (msgId=33, crc_extra=104)
    payload = struct.pack(
        "<IiiiihhhH",
        int(time.time() * 1000) & 0xFFFFFFFF,
        int(13.0339 * 1e7),   # Chennai / Mylapore lat
        int(80.2619 * 1e7),   # lon
        int((alt_m + 12.0) * 1000),
        int(alt_m * 1000),
        420,
        -110,
        15,
        18500,
    )
    header = struct.pack("<BBBBBBHB", 0xFD, len(payload), 0, 0, seq & 0xFF, 14, 1, 33 & 0xFF)
    # 24-bit msgId = 33 -> bytes: 33, 0, 0
    hdr = bytes([0xFD, len(payload), 0, 0, seq & 0xFF, 14, 1, 33, 0, 0])
    crc = mavlink_v2_crc(hdr[1:] + payload, 104)
    pkt = hdr + payload + struct.pack("<H", crc)
    sock.sendto(pkt, (HOST, 14550))


def send_coap_rfc7252(sock: socket.socket, msg_id: int, moisture: float, temp_c: float):
    # RFC 7252 Confirmable POST (0x40), Code 0.02 (POST=0x02), Uri-Path="field-02"
    uri = b"field-02"
    opt = bytes([(11 << 4) | len(uri)]) + uri
    payload = json.dumps({"soil_moisture": moisture, "temp_c": temp_c, "battery_v": 3.62}).encode("utf-8")
    pkt = struct.pack("!BBH", 0x40, 0x02, msg_id & 0xFFFF) + opt + b"\xFF" + payload
    sock.sendto(pkt, (HOST, 5683))


def send_mqtt_v311(topic: str, data: dict):
    with socket.create_connection((HOST, 1883), timeout=2.0) as s:
        # CONNECT packet
        client_id = b"eway69-edge-sim"
        var_hdr = b"\x00\x04MQTT\x04\x02\x00\x3C"
        connect_body = var_hdr + struct.pack("!H", len(client_id)) + client_id
        s.sendall(bytes([0x10, len(connect_body)]) + connect_body)
        _ = s.recv(4)  # CONNACK

        # PUBLISH QoS 0
        t_bytes = topic.encode("utf-8")
        p_bytes = json.dumps(data).encode("utf-8")
        pub_body = struct.pack("!H", len(t_bytes)) + t_bytes + p_bytes
        # Encode variable length
        rem = len(pub_body)
        rem_bytes = bytearray()
        while True:
            digit = rem % 128
            rem //= 128
            if rem > 0:
                digit |= 0x80
            rem_bytes.append(digit)
            if rem == 0:
                break
        s.sendall(b"\x30" + bytes(rem_bytes) + pub_body)


def send_opcua_plc(node_id: str, rpm: int, temp_c: float):
    with socket.create_connection((HOST, 4840), timeout=2.0) as s:
        msg = {
            "device_token": "ew69-plc-edge-01",
            "silo": "opcua://siemens-s7-line-01",
            "node_id": node_id,
            "data": {"rpm": rpm, "bearing_temp_c": temp_c, "line_state": "RUNNING"},
        }
        s.sendall((json.dumps(msg) + "\n").encode("utf-8"))
        _ = s.recv(128)


if __name__ == "__main__":
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print("Streaming 5 live cycles across MAVLink (:14550), CoAP (:5683), MQTT (:1883), and OPC UA (:4840)...")
    for i in range(1, 6):
        alt = 115.0 + i * 2.5
        send_mavlink_v2(udp, i, alt)
        send_coap_rfc7252(udp, 1000 + i, round(31.2 + i * 0.4, 1), round(28.5 + i * 0.2, 1))
        send_mqtt_v311("factory/line-a/telemetry", {"batch_id": 500 + i, "units_min": 142 + i, "ok": True})
        send_opcua_plc("ns=2;s=TurbineMainDrive", 3400 + i * 15, round(62.4 + i * 0.3, 1))
        print(f"[Cycle {i}/5] Dispatched MAVLink (alt={alt}m) + CoAP + MQTT + OPC UA")
        time.sleep(1.2)
    print("Done! Check http://localhost:8069/ to inspect all 20 stitched envelopes.")
