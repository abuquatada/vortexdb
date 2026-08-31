# 🎬 VortexDB — 5-Minute Demo Recording Guide

> **Video Title:** VortexDB — Zero-Dependency In-Memory & Time-Series Engine
> **Duration:** 5:00 Minutes
> **Recording Tool:** OBS Studio / Windows Game Bar (`Win+G`) / Any screen recorder

---

## 🖥️ Setup Before Recording

### Step 1: Clean Environment
```powershell
cd d:\Hackthon
Remove-Item -Recurse -Force data -ErrorAction SilentlyContinue
Remove-Item -Recurse -Force __pycache__ -ErrorAction SilentlyContinue
```

### Step 2: Open 3 Terminal Windows
- **Terminal 1** → Will run the VortexDB server
- **Terminal 2** → Will run CLI client (main demo commands)
- **Terminal 3** → Will run Pub/Sub publisher + benchmark

### Step 3: Open Browser
- Open Chrome/Edge to `http://localhost:8080` (will show error until server starts — that's fine)

### Step 4: Screen Layout
```
┌──────────────────────┬──────────────────────┐
│                      │                      │
│   Terminal (main)    │   Browser            │
│                      │   localhost:8080      │
│                      │                      │
└──────────────────────┴──────────────────────┘
```

### Step 5: Verify Everything Works (dry run)
```powershell
python verify_build.py
python vortexdb.py --test
```

---

## 🎥 START RECORDING HERE

---

### ▶️ Part 1: Introduction & Zero-Dependency Proof (0:00 – 0:45)

**🎤 SAY:**
> "Hi everyone! This is VortexDB — a high-performance in-memory database, time-series engine, and live web studio, built with 100% Python standard library for the Zero Dependency Hackathon 2026. Let me prove the zero-dependency claim first."

**⌨️ TYPE in Terminal 1:**
```
python verify_build.py
```

**🎤 SAY (while output appears):**
> "Our AST analyzer scans every Python file and confirms all imports are standard library. The manifest is empty. And we get two identical SHA-256 hashes proving a reproducible build."

**📌 POINT AT these lines in the output:**
- `pyproject.toml: Runtime dependencies manifest is completely empty.`
- `AST Static Analysis: 100% of imported modules belong to Python Standard Library.`
- `Reproducible Build: CONFIRMED (both hashes are byte-identical)`
- `ALL VERIFICATION CHECKS PASSED`

**⌨️ THEN TYPE (quick proof):**
```
type pyproject.toml
```

**🎤 SAY:**
> "And here's the manifest — dependencies is an empty list. Zero packages."

**📌 POINT AT:** `dependencies = []`

---

### ▶️ Part 2: Server Boot & Multi-Model Data (0:45 – 1:45)

**🎤 SAY:**
> "Let's start the server. One command launches both the RESP wire protocol engine on port 6379 and the embedded web studio on port 8080."

**⌨️ TYPE in Terminal 1:**
```
python vortexdb.py
```

**📌 WAIT for:** Server startup messages (takes ~1 second)

**🎤 SAY:**
> "VortexDB speaks the Redis RESP protocol natively. Any Redis client — redis-cli, redis-py, ioredis — can connect without modification. Let me show you with our built-in CLI."

**⌨️ SWITCH to Terminal 2 and TYPE:**
```
python vortexdb.py --cli
```

**📌 WAIT for:** `127.0.0.1:6379>` prompt

**⌨️ NOW TYPE these commands one by one (copy-paste each line):**

```
PING
```
*(expect: PONG)*

```
SET user:100 "Alice" EX 120
```
*(expect: OK)*

```
GET user:100
```
*(expect: "Alice")*

```
TTL user:100
```
*(expect: integer ~118)*

**🎤 SAY:**
> "Strings with TTL expiration. Now hash maps..."

```
HSET device:iot1 model "VortexX" firmware "2.1.0" status "online"
```
*(expect: integer 3)*

```
HGETALL device:iot1
```
*(expect: 6 lines showing key-value pairs)*

**🎤 SAY:**
> "Lists and sets..."

```
LPUSH job:queue "task_alpha" "task_beta" "task_gamma"
```
*(expect: integer 3)*

```
RPOP job:queue
```
*(expect: "task_alpha")*

```
SADD group:a "user1" "user2" "user3"
```
*(expect: integer 3)*

```
SADD group:b "user2" "user3" "user4"
```
*(expect: integer 3)*

```
SINTER group:a group:b
```
*(expect: "user2", "user3")*

**🎤 SAY:**
> "Set intersection, all with standard library dict and set primitives. No Redis, no SQLite, no packages."

---

### ▶️ Part 3: Time-Series Ingestion & Aggregation (1:45 – 2:45)

**🎤 SAY:**
> "Now the time-series subsystem — built on circular ring buffers with binary search via Python's bisect module."

**⌨️ TYPE in Terminal 2 (same CLI session):**

```
TS.CREATE sensor:temperature RETENTION 86400000
```
*(expect: OK)*

```
TS.ADD sensor:temperature 1000 22.5
```
*(expect: :1000)*

```
TS.ADD sensor:temperature 2000 24.1
```
*(expect: :2000)*

```
TS.ADD sensor:temperature 3000 26.8
```
*(expect: :3000)*

```
TS.ADD sensor:temperature 4000 23.2
```
*(expect: :4000)*

```
TS.ADD sensor:temperature 5000 25.0
```
*(expect: :5000)*

**🎤 SAY:**
> "Five data points ingested. Now let's query with aggregation..."

```
TS.RANGE sensor:temperature - + AGGREGATION avg
```
*(expect: timestamp + average value)*

```
TS.RANGE sensor:temperature - + AGGREGATION max
```
*(expect: timestamp + max value 26.8)*

```
TS.LATEST sensor:temperature
```
*(expect: :5000, "25.0")*

**🎤 SAY:**
> "Range queries with on-the-fly statistical aggregation — average, max, min, sum, count — all in O(log N) using bisect."

---

### ▶️ Part 4: Pub/Sub & Transactions (2:45 – 3:30)

**🎤 SAY:**
> "VortexDB includes a real-time pub/sub broker with pattern wildcards. Let me subscribe to a pattern..."

**⌨️ TYPE in Terminal 2:**

```
PSUBSCRIBE telemetry:*
```
*(expect: "psubscribe", "telemetry:*", :1 — terminal will now listen)*

**⌨️ SWITCH to Terminal 3 and TYPE:**
```
python vortexdb.py --cli
```

**📌 WAIT for prompt, then TYPE:**

```
PUBLISH telemetry:sensors "Pressure alert: 120 PSI"
```
*(expect: :1)*

**📌 SWITCH BACK to Terminal 2 — show the message arrived instantly**

**🎤 SAY:**
> "The subscriber got the message instantly via fnmatch pattern matching. Now atomic transactions..."

**⌨️ Press Ctrl+C in Terminal 2 to exit subscribe mode, then reconnect:**
```
python vortexdb.py --cli
```

**⌨️ TYPE transaction commands:**

```
MULTI
```
*(expect: OK)*

```
INCR account:alice
```
*(expect: QUEUED)*

```
INCR account:bob
```
*(expect: QUEUED)*

```
EXEC
```
*(expect: :1, :1)*

**🎤 SAY:**
> "MULTI/EXEC transactions with isolated command queues. Both increments execute atomically."

---

### ▶️ Part 5: Web Studio Tour (3:30 – 4:15)

**📌 SWITCH to Browser — click on `http://localhost:8080`** (refresh if needed)

**🎤 SAY:**
> "This is the embedded Web Studio. Zero external CDN dependencies — no React, no Chart.js, no Google Fonts. Everything is self-contained inside vortexdb.py."

**📌 DO these actions on screen:**

1. **Point at the metric cards** (total keys, ops count, uptime)
   > "Live auto-refreshing metrics..."

2. **Click on the time-series chart** — select `sensor:temperature`
   > "Our time-series data rendered on HTML5 Canvas with bezier curves..."

3. **Hover over the chart** to show tooltips
   > "Interactive hover tooltips, all vanilla JavaScript."

4. **Use the query terminal** in the dashboard — type `DBSIZE` and press Execute
   > "Built-in query terminal — you can run commands right from the browser."

5. **Type `INFO` in the query terminal** and press Execute
   > "Full server info, just like Redis."

---

### ▶️ Part 6: Crash Recovery (4:15 – 4:45)

**🎤 SAY:**
> "What about durability? VortexDB has a dual persistence layer — Write-Ahead Log with CRC32 checksums and atomic RDB snapshots. Let's test crash recovery."

**⌨️ TYPE in Terminal 2 (CLI):**

```
SET persistent:tx "Critical Transaction #9842"
```
*(expect: OK)*

```
SAVE
```
*(expect: OK)*

**📌 SWITCH to Terminal 1 (server) and press Ctrl+C to kill it**

**🎤 SAY:**
> "Server killed. Now let's restart and see if our data survived..."

**⌨️ TYPE in Terminal 1:**
```
python vortexdb.py
```

**📌 POINT AT startup logs mentioning WAL replay / snapshot restore**

**⌨️ SWITCH to Terminal 2, reconnect and verify:**
```
python vortexdb.py --cli
```

```
GET persistent:tx
```
*(expect: "Critical Transaction #9842")*

**🎤 SAY:**
> "Data recovered perfectly from the WAL. Binary frames with struct.pack and CRC32 integrity checks — all standard library."

---

### ▶️ Part 7: Benchmark & Wrap-up (4:45 – 5:00)

**📌 FIRST: Ctrl+C Terminal 1 server, then run benchmark:**

**⌨️ TYPE in Terminal 1:**
```
python vortexdb.py --bench
```

**🎤 SAY (while benchmark runs, ~3-5 seconds):**
> "Our built-in multi-threaded benchmark suite across 20 concurrent sessions..."

**📌 WAIT for results table to appear**

**🎤 SAY:**
> "185,000 PING operations per second, 88,000 SET, 116,000 GET — with sub-millisecond median latency. All pure Python standard library."

**🎤 FINAL:**
> "VortexDB: a wire-compatible Redis engine, time-series streaming, pub/sub, WAL durability, and a live glassmorphism web studio — all in a single 3,200-line Python file with zero dependencies. Thank you for watching!"

---

## 🛑 STOP RECORDING HERE

---

## 📋 Quick Command Cheat Sheet (for copy-paste during recording)

### Terminal 1 Commands
```
python verify_build.py
type pyproject.toml
python vortexdb.py
python vortexdb.py --bench
```

### Terminal 2 Commands (CLI Session)
```
python vortexdb.py --cli
PING
SET user:100 "Alice" EX 120
GET user:100
TTL user:100
HSET device:iot1 model "VortexX" firmware "2.1.0" status "online"
HGETALL device:iot1
LPUSH job:queue "task_alpha" "task_beta" "task_gamma"
RPOP job:queue
SADD group:a "user1" "user2" "user3"
SADD group:b "user2" "user3" "user4"
SINTER group:a group:b
TS.CREATE sensor:temperature RETENTION 86400000
TS.ADD sensor:temperature 1000 22.5
TS.ADD sensor:temperature 2000 24.1
TS.ADD sensor:temperature 3000 26.8
TS.ADD sensor:temperature 4000 23.2
TS.ADD sensor:temperature 5000 25.0
TS.RANGE sensor:temperature - + AGGREGATION avg
TS.RANGE sensor:temperature - + AGGREGATION max
TS.LATEST sensor:temperature
PSUBSCRIBE telemetry:*
MULTI
INCR account:alice
INCR account:bob
EXEC
SET persistent:tx "Critical Transaction #9842"
SAVE
GET persistent:tx
```

### Terminal 3 Commands
```
python vortexdb.py --cli
PUBLISH telemetry:sensors "Pressure alert: 120 PSI"
```

### Browser Actions
```
Open: http://localhost:8080
1. Point at metric cards
2. Select sensor:temperature in chart
3. Hover chart for tooltips
4. Type DBSIZE in query terminal → Execute
5. Type INFO in query terminal → Execute
```

---

## ⚠️ If Something Goes Wrong

| Problem | Fix |
|---|---|
| Port 6379 already in use | `python vortexdb.py -p 6380` and use `python vortexdb.py --cli -p 6380` |
| Port 8080 already in use | `python vortexdb.py --http-port 8081` and open `localhost:8081` |
| CLI won't connect | Make sure server (Terminal 1) is running first |
| Browser shows nothing | Hard refresh: `Ctrl+Shift+R` |
| Old data from previous run | Delete `data/` folder before starting |
| PSUBSCRIBE stuck | Press `Ctrl+C` to exit, then `python vortexdb.py --cli` to reconnect |
