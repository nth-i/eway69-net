import socket
import struct
import time

HOST = "127.0.0.1"
PORT = 14550

def build_mavlink_v2(seq: int, sys_id: int, comp_id: int, msg_id: int, payload: bytes) -> bytes:
    header = struct.pack(
        "<BBBBBBBHB",
        0xFD,
        len(payload),
        0,
        0,
        seq & 0xFF,
        sys_id & 0xFF,
        comp_id & 0xFF,
        msg_id & 0xFFFF,
        (msg_id >> 16) & 0xFF,
    )
    crc_dummy = b"\xaa\xbb"
    return header + payload + crc_dummy

def send_demo_stream():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print(f"Streaming binary MAVLink v2 packets to {HOST}:{PORT}...")
    for seq in range(5):
        hb_payload = struct.pack("<IBBBBB", 0, 2, 3, 81, 4, 3)
        hb_pkt = build_mavlink_v2(seq * 2, sys_id=14, comp_id=1, msg_id=0, payload=hb_payload)
        sock.sendto(hb_pkt, (HOST, PORT))

        lat = int((59.4374 + seq * 0.0005) * 1e7)
        lon = int((24.7548 + seq * 0.0007) * 1e7)
        alt_msl = int(142.0 * 1000)
        rel_alt = int((119.0 + seq * 1.5) * 1000)
        gp_payload = struct.pack("<IiiiihhhH", seq * 1000, lat, lon, alt_msl, rel_alt, 1200, 350, 0, 8500)
        gp_pkt = build_mavlink_v2(seq * 2 + 1, sys_id=14, comp_id=1, msg_id=33, payload=gp_payload)
        sock.sendto(gp_pkt, (HOST, PORT))

        print(f"[{seq+1}/5] Sent HEARTBEAT + GLOBAL_POSITION_INT (sys_id=14, agl_m={119.0 + seq * 1.5})")
        time.sleep(1.0)

if __name__ == "__main__":
    send_demo_stream()
