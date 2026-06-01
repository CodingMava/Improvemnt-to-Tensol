import hashlib
import time
import sqlite3
from flask import Flask, request, jsonify, render_template_string
from threading import Thread

app = Flask(__name__)

# State and config
stats = {"total_raw_events": 0, "current_buffer": 0, "total_dispatched_batches": 0}
BATCH_WINDOW_SECONDS = 15
processing_active = False

def init_db():
    conn = sqlite3.connect('event_buffer.db')
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS error_events (signature TEXT, payload TEXT)''')
    conn.commit()
    conn.close()

init_db()

def process_batch():
    global processing_active, stats, BATCH_WINDOW_SECONDS
    time.sleep(BATCH_WINDOW_SECONDS)
    
    conn = sqlite3.connect('event_buffer.db')
    c = conn.cursor()
    c.execute("SELECT signature FROM error_events")
    events = c.fetchall()
    
    if events:
        unique_batches = len(set([e[0] for e in events]))
        stats["total_dispatched_batches"] += unique_batches
        stats["current_buffer"] = 0
        
        c.execute("DELETE FROM error_events")
        conn.commit()
        
    conn.close()
    processing_active = False

@app.route('/stats')
def get_stats():
    return jsonify(stats)

@app.route('/config', methods=['POST'])
def update_config():
    global BATCH_WINDOW_SECONDS
    BATCH_WINDOW_SECONDS = int(request.json.get('window', 15))
    return jsonify({"status": "updated"})

@app.route('/webhook/sentry', methods=['POST'])
def sentry_ingest():
    global processing_active, stats
    data = request.json or {}
    
    signature = hashlib.md5(data.get('stack_trace', '').encode('utf-8')).hexdigest()
    
    conn = sqlite3.connect('event_buffer.db')
    c = conn.cursor()
    c.execute("INSERT INTO error_events (signature, payload) VALUES (?, ?)", (signature, str(data)))
    conn.commit()
    conn.close()

    stats["total_raw_events"] += 1
    stats["current_buffer"] += 1

    if not processing_active:
        processing_active = True
        Thread(target=process_batch).start()

    return jsonify({"status": "buffered"}), 202

# The frontend UI embedded directly as a string
HTML_UI = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>Tensol Pipeline Simulator</title>
    <style>
        :root { --sentry-color: #ef4444; --buffer-color: #38bdf8; --ai-color: #a855f7; }
        body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, sans-serif; background: #020617; color: white; height: 100vh; display: flex; flex-direction: column; align-items: center; justify-content: center; overflow: hidden; }
        .controls { background: rgba(255,255,255,0.05); padding: 20px 40px; border-radius: 12px; margin-bottom: 50px; text-align: center; border: 1px solid rgba(255,255,255,0.1); z-index: 10;}
        .slider-container { margin-top: 15px; font-size: 0.9rem; color: #94a3b8; }
        input[type=range] { vertical-align: middle; margin-left: 10px; cursor: pointer; }
        button { background: #ef4444; color: white; border: none; padding: 12px 24px; font-weight: bold; border-radius: 8px; cursor: pointer; }
        button:disabled { opacity: 0.5; }
        .pipeline { display: flex; justify-content: space-between; width: 900px; position: relative; }
        .node { background: rgba(255,255,255,0.05); border: 1px solid rgba(255,255,255,0.1); border-radius: 16px; width: 220px; padding: 30px 20px; text-align: center; z-index: 2; transition: all 0.3s; }
        .node-title { font-size: 0.8rem; text-transform: uppercase; color: #94a3b8; margin-bottom: 15px; }
        .node-value { font-size: 3.5rem; font-weight: 700; }
        #node-sentry { border-top: 4px solid var(--sentry-color); color: var(--sentry-color); }
        #node-buffer { border-top: 4px solid var(--buffer-color); color: var(--buffer-color); transform: scale(1.05); }
        #node-ai { border-top: 4px solid var(--ai-color); color: var(--ai-color); }
        .status-text { margin-top: 40px; font-family: monospace; color: #94a3b8; height: 20px; }
        .data-packet { position: absolute; top: 50%; border-radius: 50%; opacity: 0; z-index: 3; }
        .packet-raw { width: 12px; height: 12px; background: var(--sentry-color); animation: shootRight 0.6s linear forwards; }
        .packet-batch { width: 24px; height: 24px; background: var(--ai-color); animation: shootRightBatch 1s ease-in-out forwards; }
        @keyframes shootRight { 0% { left: 15%; opacity: 1; } 100% { left: 50%; opacity: 0; } }
        @keyframes shootRightBatch { 0% { left: 50%; opacity: 1; transform: translateY(-50%) scale(1); } 50% { transform: translateY(-50%) scale(1.5); } 100% { left: 85%; opacity: 0; transform: translateY(-50%) scale(1); } }
        .glow-buffer { box-shadow: 0 0 40px rgba(56, 189, 248, 0.4); }
        .glow-ai { box-shadow: 0 0 40px rgba(168, 85, 247, 0.4); }
    </style>
</head>
<body>
    <div class="controls">
        <h2>Simulate Production Traffic</h2>
        <button id="trigger-btn" onclick="triggerFlood()">Trigger Sentry Webhook Flood</button>
        <div class="slider-container">
            Aggregation Window: <span id="window-display">15</span>s
            <input type="range" min="5" max="30" value="15" onchange="updateWindow(this.value)">
        </div>
    </div>

    <div class="pipeline" id="pipeline-container">
        <div class="node" id="node-sentry">
            <div class="node-title">Raw Webhooks</div>
            <div class="node-value" id="raw-count">0</div>
        </div>
        <div class="node" id="node-buffer">
            <div class="node-title">Stateful Buffer</div>
            <div class="node-value" id="buffer-count">0</div>
        </div>
        <div class="node" id="node-ai">
            <div class="node-title">AI Dispatches</div>
            <div class="node-value" id="ai-count">0</div>
        </div>
    </div>

    <div class="status-text" id="status-console">> System idling. Ready for ingestion.</div>

    <script>
        let lastRaw = 0; let lastDispatched = 0;
        const statusConsole = document.getElementById('status-console');

        function updateWindow(val) {
            document.getElementById('window-display').innerText = val;
            fetch('/config', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({window: val})
            });
        }

        function triggerFlood() {
            document.getElementById('trigger-btn').disabled = true;
            statusConsole.innerText = "> FATAL ERROR DETECTED: Incoming webhook spike...";
            statusConsole.style.color = "#ef4444";

            for(let i=0; i<8; i++) {
                setTimeout(() => {
                    fetch('/webhook/sentry', {
                        method: 'POST',
                        headers: {'Content-Type': 'application/json'},
                        body: JSON.stringify({error: "Timeout", stack_trace: "Line 42 openclaw_worker.py"})
                    }).catch(err => {
                        statusConsole.innerText = "> CONNECTION ERROR: Is app.py running?";
                        statusConsole.style.color = "#ef4444";
                    });
                }, i * 150); 
            }
            setTimeout(() => { document.getElementById('trigger-btn').disabled = false; }, 3000);
        }

        function createPacket(type) {
            const packet = document.createElement('div');
            packet.className = `data-packet ${type === 'raw' ? 'packet-raw' : 'packet-batch'}`;
            if(type === 'raw') packet.style.marginTop = `${(Math.random() - 0.5) * 40}px`;
            document.getElementById('pipeline-container').appendChild(packet);
            setTimeout(() => packet.remove(), 1000);
        }

        setInterval(() => {
            fetch('/stats').then(res => res.json()).then(data => {
                document.getElementById('raw-count').innerText = data.total_raw_events;
                document.getElementById('buffer-count').innerText = data.current_buffer;
                document.getElementById('ai-count').innerText = data.total_dispatched_batches;

                if (data.total_raw_events > lastRaw) {
                    for(let i=0; i<(data.total_raw_events - lastRaw); i++) setTimeout(() => createPacket('raw'), i*100);
                    document.getElementById('node-buffer').classList.add('glow-buffer');
                    lastRaw = data.total_raw_events;
                }

                if (data.current_buffer > 0) {
                    statusConsole.innerText = `> Aggregating ${data.current_buffer} identical events...`;
                    statusConsole.style.color = "#38bdf8";
                } else {
                    document.getElementById('node-buffer').classList.remove('glow-buffer');
                }

                if (data.total_dispatched_batches > lastDispatched) {
                    createPacket('batch');
                    document.getElementById('node-ai').classList.add('glow-ai');
                    statusConsole.innerText = `> SUCCESS: Sent 1 enriched payload to AI.`;
                    statusConsole.style.color = "#a855f7";
                    setTimeout(() => {
                        document.getElementById('node-ai').classList.remove('glow-ai');
                        if(document.getElementById('buffer-count').innerText === "0") {
                            statusConsole.innerText = "> System idling.";
                            statusConsole.style.color = "#94a3b8";
                        }
                    }, 4000);
                    lastDispatched = data.total_dispatched_batches;
                }
            }).catch(() => {
                statusConsole.innerText = "> DISCONNECTED: Cannot reach backend.";
                statusConsole.style.color = "#ef4444";
            });
        }, 400);
    </script>
</body>
</html>
"""

@app.route('/')
def dashboard():
    return render_template_string(HTML_UI)

if __name__ == '__main__':
    app.run(port=5000)