import struct
import json
import time

# Custom 14-byte binary header:
# ! = Network byte order (Big-Endian)
# B = Packet Type (1 byte: 1=Telemetry, 2=Control, 3=ACK)
# B = Node ID (1 byte: 1 to 255)
# I = Sequence Number (4 bytes: integer)
# d = Timestamp in ms (8 bytes: float)
HEADER_FORMAT = "!BBId"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

PKT_TELEMETRY = 1
PKT_CONTROL = 2
PKT_ACK = 3

def pack_packet(pkt_type: int, node_id: int, seq_num: int, payload: dict) -> bytes:
    """Packs our 14-byte header + JSON data into raw bytes for UDP."""
    timestamp = time.time() * 1000.0
    header = struct.pack(HEADER_FORMAT, pkt_type, node_id, seq_num, timestamp)
    body = json.dumps(payload).encode("utf-8")
    return header + body

def unpack_packet(raw_bytes: bytes) -> dict:
    """Unpacks incoming raw UDP bytes back into readable Python data."""
    if len(raw_bytes) < HEADER_SIZE:
        raise ValueError("Corrupted or truncated UDP packet")

    pkt_type, node_id, seq_num, timestamp = struct.unpack(
        HEADER_FORMAT, raw_bytes[:HEADER_SIZE]
    )
    body_str = raw_bytes[HEADER_SIZE:].decode("utf-8")
    payload = json.loads(body_str) if body_str else {}
    latency_ms = max(0.0, (time.time() * 1000.0) - timestamp)

    return {
        "type": pkt_type,
        "node_id": node_id,
        "seq": seq_num,
        "timestamp": timestamp,
        "latency_ms": round(latency_ms, 2),
        "payload": payload,
    }