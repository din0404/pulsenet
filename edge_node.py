import socket
import time
import random
import math
import sys
from protocol import pack_packet, unpack_packet, PKT_TELEMETRY, PKT_CONTROL, PKT_ACK

SERVER_IP = "127.0.0.1"
SERVER_PORT = 9999

def run_node(node_id: int):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", 0))  # Windows UDP socket fix
    sock.setblocking(False)

    seq_num = 1
    send_interval = 1.0        # Readable 1 packet/sec (1 Hz) default
    compact_mode = False
    simulated_loss = 0.0
    simulated_jitter_ms = 0

    # Out-of-order simulation state
    ooo_burst_count = 0        # Number of out-of-order events left in current storm
    ooo_wait_ticks = 0         # How many newer packets to let pass before releasing held packet
    held_packet = None         # Stores (seq_num, raw_datagram) to release late

    print(f"[Node {node_id}] Streaming UDP packets to {SERVER_IP}:{SERVER_PORT} at 1 Hz...")

    last_send = 0.0
    while True:
        now = time.time()

        # Check for incoming UDP Control/Chaos commands from Server
        try:
            data, _ = sock.recvfrom(4096)
            pkt = unpack_packet(data)
            if pkt["type"] == PKT_CONTROL:
                cmd = pkt["payload"]
                if "send_interval" in cmd:
                    send_interval = float(cmd["send_interval"])
                if "compact_mode" in cmd:
                    compact_mode = bool(cmd["compact_mode"])
                if "simulated_loss" in cmd:
                    simulated_loss = float(cmd["simulated_loss"])
                if "simulated_jitter_ms" in cmd:
                    simulated_jitter_ms = int(cmd["simulated_jitter_ms"])
                if cmd.get("trigger_ooo"):
                    ooo_burst_count = 4  # Arm a 4-packet out-of-order storm!
                    print(f"[Node {node_id}] [CHAOS] Out-of-order storm armed (4 packets)!")

                print(f"[Node {node_id}] Applied UDP Control (cmd_id={pkt['seq']}): {cmd}")

                # Send UDP ACK back (subject to simulated loss so server retries can be demonstrated!)
                if random.random() >= simulated_loss:
                    ack = pack_packet(PKT_ACK, node_id, pkt["seq"], {"status": "ok"})
                    sock.sendto(ack, (SERVER_IP, SERVER_PORT))
                else:
                    print(f"[Node {node_id}] [SIMULATED DROP] Dropped ACK for cmd #{pkt['seq']}")
        except BlockingIOError:
            pass

        # Transmit UDP Telemetry on schedule
        if now - last_send >= send_interval:
            last_send = now
            t = time.time()
            cpu_load = round(50 + 30 * math.sin(t + node_id) + random.uniform(-4, 4), 1)
            temp_c = round(42 + 8 * math.cos(t * 0.5) + random.uniform(-1, 1), 1)

            payload = {"cpu": cpu_load, "temp": temp_c, "hz": round(1 / send_interval, 1)}
            if not compact_mode:
                payload["diagnostics"] = f"NODE_{node_id}_VERBOSE_DIAGNOSTICS_" * 4

            raw_datagram = pack_packet(PKT_TELEMETRY, node_id, seq_num, payload)

            # High jitter (>= 80ms) also triggers occasional natural out-of-order reroutes
            if simulated_jitter_ms >= 80 and held_packet is None and ooo_burst_count == 0:
                if random.random() < (simulated_jitter_ms / 300.0):
                    ooo_burst_count = 1

            # Out-of-Order Logic: Hold 1 packet, let 1 newer packet pass it, then release late
            if ooo_burst_count > 0 and held_packet is None:
                held_packet = (seq_num, raw_datagram)
                ooo_wait_ticks = 1
                ooo_burst_count -= 1
                print(f"[Node {node_id}] [HOLDING] Seq #{seq_num} in buffer to simulate network reroute...")
            else:
                # Normal send (with optional simulated drop & jitter)
                if random.random() >= simulated_loss:
                    if simulated_jitter_ms > 0:
                        time.sleep(random.uniform(0, simulated_jitter_ms / 1000.0))
                    sock.sendto(raw_datagram, (SERVER_IP, SERVER_PORT))
                else:
                    print(f"[Node {node_id}] [SIMULATED DROP] Seq #{seq_num}")

                # Check if it's time to release the held packet out of order
                if held_packet is not None:
                    if ooo_wait_ticks > 0:
                        ooo_wait_ticks -= 1
                    else:
                        late_seq, late_bytes = held_packet
                        held_packet = None
                        time.sleep(0.08)  # Slight delay so it arrives clearly after the newer packet
                        sock.sendto(late_bytes, (SERVER_IP, SERVER_PORT))
                        print(f"[Node {node_id}] [RELEASED LATE] Sent old Seq #{late_seq} after #{seq_num}!")

            seq_num += 1

        time.sleep(0.005)

if __name__ == "__main__":
    nid = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    run_node(nid)