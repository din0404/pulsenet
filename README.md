# PulseNet — Adaptive UDP Telemetry & Autonomous SRE Monitor

PulseNet is a real-time IoT telemetry streaming and self-healing network monitor built on raw Python UDP (`SOCK_DGRAM`) sockets. It solves two critical engineering failures in constrained remote monitoring (such as industrial sensors, smart grids, medical telemetry, and drone fleets): telemetry congestion blackouts and stale/out-of-order state corruption.

---

## Real-World Problem & Engineering Solution

1. **Preventing Stale Data Corruption (Out-of-Order Quarantine):**
   Because raw UDP is connectionless and provides no packet ordering guarantees, network rerouting and high jitter can cause delayed packets to arrive *after* newer readings. PulseNet embeds a 4-byte sequence number in a custom binary header and quarantines any late datagram (`seq <= highest_seq`), preventing outdated sensor readings from overwriting live charts or triggering false alarms.
2. **Autonomous Congestion Control (Rule-Based SRE Policy Engine):**
   In degraded wireless links, sensors that continue broadcasting verbose telemetry at high frequencies exacerbate packet loss. PulseNet monitors per-node packet loss every 6 seconds; when loss exceeds 10%, an autonomous policy engine dispatches a control datagram to strip verbose diagnostic padding (~180B to ~73B) and throttle transmission frequency (1.0 Hz to 0.4 Hz), restoring full-resolution telemetry once packet loss recovers below 5%.
3. **Selective Reliability over UDP (Stop-and-Wait ACKs):**
   Routine sensor telemetry streams continuously without blocking handshakes, while critical configuration commands (`PKT_CONTROL`) use a Stop-and-Wait acknowledgment loop (`PKT_ACK`) with up to 3 automatic retries (0.6s timeout).

---

## System Architecture

    +-----------------------+                                  +----------------------------------+
    |   Edge Sensor Node 1  | --- UDP Telemetry (Port 9999) -> |                                  |
    |    (edge_node.py 1)   | <-- UDP Control / Chaos -------- |       Central UDP Server         |
    +-----------------------+                                  |           (server.py)            |
                                                               |  - 14B Binary Unpacker (!BBId)   |
    +-----------------------+                                  |  - Stale Out-of-Order Quarantine |
    |   Edge Sensor Node 2  | --- UDP Telemetry (Port 9999) -> |  - Stop-and-Wait ACK Retries     |
    |    (edge_node.py 2)   | <-- UDP Control / Chaos -------- |  - Autonomous SRE Policy Engine  |
    +-----------------------+                                  +----------------------------------+
                                                                                |
                                                                     WebSocket Stream (/ws)
                                                                                v
                                                               +----------------------------------+
                                                               |    Live NOC Dashboard (Port 8000)|
                                                               |           (index.html)           |
                                                               +----------------------------------+

---

## Custom Wire Protocol (`!BBId`)

Every UDP datagram payload begins with a 14-byte big-endian binary header packed via Python's `struct` module:

| Offset | Size | Format | Field | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0` | 1 Byte | `B` | `pkt_type` | `0x01` Telemetry, `0x02` Control, `0x03` ACK |
| `1` | 1 Byte | `B` | `node_id` | Unique edge sensor identifier (`1`, `2`, ...) |
| `2` | 4 Bytes | `I` | `seq_num` | Monotonically increasing sequence counter |
| `6` | 8 Bytes | `d` | `timestamp` | UNIX epoch timestamp in milliseconds for latency & jitter tracking |
| `14+` | Variable | UTF-8 | `payload` | JSON sensor metrics or control parameters |

---

## Project Structure

    pulsenet/
    ├── protocol.py       # 14-byte binary header packing/unpacking (!BBId)
    ├── edge_node.py      # Simulated UDP edge sensor with chaos, jitter & out-of-order buffer
    ├── server.py         # Asyncio UDP receiver, stale-packet guard, SRE policy engine & FastAPI server
    ├── index.html        # Live NOC dashboard (Datagram anatomy, dual-node charts, per-node inspector)
    ├── requirements.txt  # Python dependencies (fastapi, uvicorn, websockets)
    ├── .gitignore        # Python & environment ignore rules
    └── README.md         # Project documentation

---

## How to Run Everything (Step-by-Step)

### Prerequisites
- Python 3.9 or higher
- VS Code or any terminal

### Step 1: Install Dependencies
Open a terminal inside the `pulsenet/` directory and run:

    pip install -r requirements.txt

### Step 2: Start the Server & Edge Nodes (3 Separate Terminals)
Open three separate terminal tabs or panes inside the `pulsenet/` folder and run one command in each:

- **Terminal 1 — Central UDP Server & Web Dashboard:**

      python server.py

  Expected output:

      [UDP Server] Listening on 127.0.0.1:9999
      INFO:     Uvicorn running on http://127.0.0.1:8000

- **Terminal 2 — Edge Sensor Node #1:**

      python edge_node.py 1

  Expected output:

      [Node 1] Streaming UDP packets to 127.0.0.1:9999 at 1 Hz...

- **Terminal 3 — Edge Sensor Node #2:**

      python edge_node.py 2

  Expected output:

      [Node 2] Streaming UDP packets to 127.0.0.1:9999 at 1 Hz...

### Step 3: Open the Live Dashboard
Open Chrome, Edge, or any browser and navigate to:

    http://127.0.0.1:8000

To stop the system at any time, press `Ctrl + C` in each of the three terminals.

---

## What You See on the Dashboard

The web interface updates every 300 ms over WebSockets and consists of six live sections:

### 1. Top Status Bar
- **Autonomous SRE Agent: Active Badge:** Confirms the background rule-based decision loop (`agentic_network_monitor`) is evaluating link health every 6 seconds.
- **UDP Port 9999 Badge:** Confirms the `asyncio` UDP server is bound and receiving raw `SOCK_DGRAM` packets.

### 2. UDP Edge Node Cards (`Node #1` & `Node #2`)
Displays real-time telemetry and packet health for each independent sensor process:
- **Rate (Hz):** Current transmission frequency (1.0 Hz during normal operation; throttled to 0.4 Hz during congestion).
- **CPU % | Temp °C:** Latest sensor values unpacked from in-order packets.
- **Payload Size (B):** Total byte size of each datagram (~180B in full diagnostic mode vs. ~73B in compact mode).
- **One-Way Latency (ms):** Transit time calculated from the sender's embedded 8-byte timestamp (< 1 ms normally; spikes when jitter is injected).
- **Packet Loss (%):** Percentage of missing sequence numbers (green when <= 10%, red when > 10%).
- **Health Counters:**
  - **Recv:** Total telemetry packets received.
  - **Drop:** Missing sequence numbers detected.
  - **Stale Blocked:** Late, out-of-order packets caught and quarantined before they could overwrite newer readings.

### 3. Inside the Live UDP Datagram (Real-Time Packet Anatomy)
Dissects the exact bytes of the latest telemetry packet arriving on port 9999:
- **14B Header Raw Hex:** Live hexadecimal dump of the big-endian header packed by `struct.pack("!BBId")`.
- **1. OS UDP Header (8 Bytes — RFC 768):** Shows Source Port, Destination Port (9999), and Total UDP Length, highlighting that standard UDP is stateless with no sequence numbers or ACKs.
- **2. Custom Binary Header (14 Bytes — `!BBId`):** Breaks down Packet Type, Node ID, Sequence #, and Timestamp.
- **3. Telemetry Payload (JSON):** Displays the raw UTF-8 payload string and shows it physically shrink when compact mode activates.

### 4. Sanitized Live Telemetry Stream (Dual-Line Chart)
Plots Node 1 CPU % (Cyan) vs. Node 2 CPU % (Purple) in real time. Because out-of-order packets are quarantined before reaching the chart history, delayed packets never corrupt the trendline, and packet loss never freezes the stream.

### 5. UDP Network Chaos Simulator (Node 1 Controls)
Allows live fault injection over UDP control packets (`PKT_CONTROL`):
- **Simulated Packet Loss Slider (0% – 50%):** Drops outgoing telemetry and `PKT_ACK` packets on Node 1.
- **Simulated Jitter Slider (0 ms – 150 ms):** Injects random per-packet transmission delays. At high jitter (`>= 80 ms`), congested routing also triggers periodic natural out-of-order packet arrivals.
- **Apply Loss & Jitter Button:** Sends the chaos settings to Node 1 via reliable UDP control and resets counters.
- **Trigger Out-of-Order Burst Button:** Arms a 4-packet out-of-order storm on Node 1—holding a packet in memory while a newer packet passes it and releasing the stale packet late to stress-test the server's stale-packet guard.

### 6. Bottom Diagnostic Panels
- **Autonomous SRE Agent Decisions & UDP Controls (Bottom-Left):** Logs when packet loss crosses 10% (triggering 0.4 Hz + `compact_mode=True`) and when loss returns below 5% (restoring 1.0 Hz + full payload).
- **Live UDP Datagram & Sequence Inspector (Bottom-Right):** Includes **`All`**, **`Node 1`**, and **`Node 2`** filter tabs to isolate per-node traffic, showing color-coded wire logs for `UDP IN` (white/grey), `SEQ GAP` / `TIMEOUT` (red), `QUARANTINED STALE` / `RETRY` (amber), and `UDP ACK` (green).

---

## Interactive Demo Walkthrough

1. **Baseline Observation:** Verify both nodes stream at 1.0 Hz with 0.0% packet loss and < 1 ms latency. Use the **`Node 1`** and **`Node 2`** tabs in the **Live UDP Datagram & Sequence Inspector** to inspect each node's stream individually, and view the live hex header in the **Inside the Live UDP Datagram** panel.
2. **Test Out-of-Order Stale Guard:** Click **Trigger Out-of-Order Burst (Node 1)** (or raise **Simulated Jitter** above `80 ms`). Node 1 will hold packets while newer packets overtake them, releasing the stale packets late. Observe the amber `QUARANTINED STALE` logs and watch `Stale Blocked` climb without disturbing the live chart.
3. **Test Congestion Self-Healing & Stop-and-Wait ACKs:** Drag **Simulated Packet Loss** on Node 1 to 35% and click **Apply Loss & Jitter**. Watch `SEQ GAP` and `RETRY` logs appear, followed within 6 seconds by the Autonomous SRE Agent throttling Node 1 to 0.4 Hz (~73B compact mode). Reset loss to 0% to watch the agent automatically restore 1.0 Hz full telemetry.