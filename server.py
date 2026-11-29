import asyncio
import json
import time
from typing import Dict, List, Set
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import uvicorn

from protocol import pack_packet, unpack_packet, PKT_TELEMETRY, PKT_CONTROL, PKT_ACK

UDP_IP = "127.0.0.1"
UDP_PORT = 9999

app = FastAPI()

nodes_state: Dict[int, dict] = {}
packet_logs: List[dict] = []
ai_logs: List[dict] = []
latest_datagram_anatomy: dict = {}
connected_websockets: List[WebSocket] = []
pending_acks: Set[int] = set()
udp_transport = None
control_seq_counter = 1000


def log_packet(msg: str, level: str = "info"):
    packet_logs.append({
        "time": time.strftime("%H:%M:%S"),
        "msg": msg,
        "level": level
    })
    if len(packet_logs) > 45:
        packet_logs.pop(0)


def log_ai(thought: str, action: str):
    ai_logs.append({
        "time": time.strftime("%H:%M:%S"),
        "thought": thought,
        "action": action
    })
    if len(ai_logs) > 15:
        ai_logs.pop(0)


class TelemetryUDPProtocol(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        global udp_transport
        udp_transport = transport
        print(f"[UDP Server] Listening on {UDP_IP}:{UDP_PORT}")

    def datagram_received(self, data: bytes, addr):
        global latest_datagram_anatomy
        try:
            pkt = unpack_packet(data)
        except Exception as e:
            log_packet(f"ERROR unpacking datagram from {addr}: {e}", "error")
            return

        nid = pkt["node_id"]
        seq = pkt["seq"]

        if nid not in nodes_state:
            nodes_state[nid] = {
                "addr": addr,
                "highest_seq": seq - 1,
                "received_count": 0,
                "dropped_count": 0,
                "ooo_count": 0,
                "stale_prevented": 0,
                "latency_ms": 0.0,
                "latest_payload": {},
                "byte_size": len(data),
                "history": []
            }

        node = nodes_state[nid]
        node["addr"] = addr

        # Update live byte-level anatomy inspector for the latest telemetry datagram
        if pkt["type"] == PKT_TELEMETRY:
            payload_bytes = len(data) - 14
            latest_datagram_anatomy = {
                "src_ip": addr[0],
                "src_port": addr[1],
                "dst_port": UDP_PORT,
                "udp_total_len": len(data) + 8,  # 8-byte RFC 768 UDP header + payload
                "app_header_bytes": 14,
                "payload_bytes": payload_bytes,
                "pkt_type_hex": f"0x0{pkt['type']} (TELEMETRY)",
                "node_id": nid,
                "seq_num": seq,
                "timestamp_ms": round(pkt["timestamp"], 1),
                "raw_hex_preview": data[:14].hex(" ").upper(),
                "payload_json": json.dumps(pkt["payload"])
            }

            highest = node["highest_seq"]

            if seq == highest + 1:
                # Normal in-order packet: accept and plot onto live state
                node["highest_seq"] = seq
                node["latest_payload"] = pkt["payload"]
                node["history"].append({
                    "t": time.strftime("%H:%M:%S"),
                    "cpu": pkt["payload"].get("cpu", 0),
                    "latency": pkt["latency_ms"]
                })
                if len(node["history"]) > 25:
                    node["history"].pop(0)

                log_packet(f"UDP IN  | Node {nid} | Seq #{seq} (In-Order) | {len(data)}B | {pkt['latency_ms']}ms", "info")

            elif seq > highest + 1:
                # Sequence gap: accept newer state immediately (non-blocking), record missing packets
                gap = seq - (highest + 1)
                node["dropped_count"] += gap
                node["highest_seq"] = seq
                node["latest_payload"] = pkt["payload"]
                node["history"].append({
                    "t": time.strftime("%H:%M:%S"),
                    "cpu": pkt["payload"].get("cpu", 0),
                    "latency": pkt["latency_ms"]
                })
                if len(node["history"]) > 25:
                    node["history"].pop(0)

                log_packet(f"SEQ GAP | Node {nid} | Jumped #{highest} -> #{seq} ({gap} missing)", "error")

            elif seq <= highest:
                # Out-of-order late packet: QUARANTINE so old data does NOT overwrite current state!
                node["ooo_count"] += 1
                node["stale_prevented"] += 1
                if node["dropped_count"] > 0:
                    node["dropped_count"] -= 1
                log_packet(
                    f"QUARANTINED STALE | Node {nid} | Blocked late Seq #{seq} from overwriting current #{highest}!",
                    "warn"
                )

            node["received_count"] += 1
            node["latency_ms"] = pkt["latency_ms"]
            node["byte_size"] = len(data)

        elif pkt["type"] == PKT_ACK:
            cmd_id = pkt["seq"]
            pending_acks.discard(cmd_id)
            log_packet(f"UDP ACK | Node {nid} confirmed control cmd #{cmd_id}", "success")


async def send_reliable_udp_control(node_id: int, command_dict: dict):
    global control_seq_counter
    if node_id not in nodes_state or udp_transport is None:
        return f"Node {node_id} not connected."

    control_seq_counter += 1
    cmd_id = control_seq_counter
    pending_acks.add(cmd_id)
    addr = nodes_state[node_id]["addr"]
    pkt = pack_packet(PKT_CONTROL, node_id, cmd_id, command_dict)

    for attempt in range(1, 4):
        udp_transport.sendto(pkt, addr)
        if attempt == 1:
            log_packet(f"UDP OUT | Control #{cmd_id} -> Node {node_id}: {command_dict}", "info")
        else:
            log_packet(f"RETRY {attempt}/3 | Re-sending UDP Control #{cmd_id} -> Node {node_id} (No ACK)", "warn")

        await asyncio.sleep(0.6)
        if cmd_id not in pending_acks:
            return f"Node {node_id} ACKed control #{cmd_id} on attempt {attempt}."

    pending_acks.discard(cmd_id)
    log_packet(f"TIMEOUT | Node {node_id} failed to ACK control #{cmd_id} after 3 retries", "error")
    return f"Control #{cmd_id} timed out after 3 retries."


async def agentic_network_monitor():
    while True:
        await asyncio.sleep(6)
        if not nodes_state:
            continue

        for nid, st in list(nodes_state.items()):
            total = st["received_count"] + st["dropped_count"]
            loss_pct = round((st["dropped_count"] / total) * 100, 1) if total > 0 else 0.0
            current_hz = st["latest_payload"].get("hz", 1.0)
            byte_size = st["byte_size"]

            if loss_pct > 10.0 and current_hz >= 0.8:
                res = await send_reliable_udp_control(nid, {"send_interval": 2.5, "compact_mode": True})
                log_ai(
                    f"Node {nid} packet loss reached {loss_pct}% ({st['dropped_count']} dropped). High payload size ({byte_size}B) at {current_hz}Hz is saturating link.",
                    f"Policy Triggered -> Throttled Node {nid} to 0.4Hz + Compact Mode ({res})"
                )
            elif loss_pct < 5.0 and current_hz < 0.8:
                res = await send_reliable_udp_control(nid, {"send_interval": 1.0, "compact_mode": False})
                log_ai(
                    f"Node {nid} packet loss stabilized at {loss_pct}%. Link healthy for full-resolution telemetry.",
                    f"Policy Triggered -> Restored Node {nid} to 1.0Hz + Full Payload ({res})"
                )


@app.on_event("startup")
async def startup_event():
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(
        lambda: TelemetryUDPProtocol(),
        local_addr=(UDP_IP, UDP_PORT)
    )
    asyncio.create_task(agentic_network_monitor())
    asyncio.create_task(broadcast_dashboard_state())


async def broadcast_dashboard_state():
    while True:
        await asyncio.sleep(0.3)
        if connected_websockets:
            state_payload = json.dumps({
                "nodes": nodes_state,
                "packet_logs": packet_logs,
                "ai_logs": ai_logs,
                "anatomy": latest_datagram_anatomy
            })
            for ws in list(connected_websockets):
                try:
                    await ws.send_text(state_payload)
                except Exception:
                    connected_websockets.remove(ws)


@app.post("/chaos/{node_id}")
async def inject_chaos(node_id: int, loss: float = 0.0, jitter: int = 0):
    res = await send_reliable_udp_control(node_id, {
        "simulated_loss": loss,
        "simulated_jitter_ms": jitter
    })
    if node_id in nodes_state:
        nodes_state[node_id]["received_count"] = 0
        nodes_state[node_id]["dropped_count"] = 0
        nodes_state[node_id]["ooo_count"] = 0
        nodes_state[node_id]["stale_prevented"] = 0
    return {"status": res}


@app.post("/chaos/{node_id}/out-of-order")
async def trigger_out_of_order(node_id: int):
    res = await send_reliable_udp_control(node_id, {"trigger_ooo": True})
    return {"status": res}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    connected_websockets.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in connected_websockets:
            connected_websockets.remove(websocket)


@app.get("/")
async def get_dashboard():
    with open("index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000)