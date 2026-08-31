# 📜 STDLIB.md — Standard Library Substitution Matrix & Architecture

> **VortexDB** was constructed strictly with **100% Python Standard Library**. Zero third-party dependencies, zero binary C-extensions, and an empty `pyproject.toml` runtime dependency manifest (`dependencies = []`).

---

## 🔄 Comprehensive Substitution Matrix

| # | Package Replaced | Downloads/wk | Stdlib Replacement | Why Stdlib? | Implementation in VortexDB |
|---|---|---|---|---|---|
| **1** | `redis-server` / `redis-py` | ~12M | `socket` + `selectors` | Building the *server itself* is the project — no client library gives us that. | Non-blocking TCP event loop (`selectors.DefaultSelector`) multiplexing 1000+ concurrent clients with full RESP2/RESP3 framing. |
| **2** | `fastapi` / `flask` / `uvicorn` | ~30M / ~8M | `http.server.ThreadingHTTPServer` + `urllib.parse` | A web framework would be the largest dependency in the tree. `http.server` handles routing and JSON responses adequately for a dashboard. | Embedded multi-threaded HTTP REST API serving telemetry endpoints and single-page glassmorphism dashboard. |
| **3** | `pydantic` / `attrs` | ~30M / ~8M | `dataclasses` + `typing` | `dataclasses` provides slots, defaults, and type hints with zero runtime overhead — exactly what we need, nothing more. | Strictly typed `Entry`, `TimeSeriesBuffer`, `ClientSession` structures. |
| **4** | `apscheduler` / `schedule` | ~2M | `heapq` + `time.time` | A scheduler library is overkill for one job (TTL sweep). A min-heap is 4 lines of code and $O(\log N)$ guaranteed. | Active TTL key expiration via priority queue min-heap ordered by epoch timestamps. |
| **5** | `pandas` / `numpy` / `scipy` | ~60M / ~45M | `bisect` + `math` + `collections.deque` | Pulling in NumPy for binary search and mean/max is a 25MB dependency for 10 lines of stdlib. | Fixed-size circular ring buffer with $O(\log N)$ bisect lookups and analytical aggregations. |
| **6** | `cryptography` / `crcmod` | ~20M | `zlib.crc32` | CRC32 is sufficient for WAL frame integrity (detecting corruption, not adversarial tampering). The stdlib provides it in C. | Binary WAL integrity verification and RDB snapshot checksum validation. |
| **7** | `msgpack` / `protobuf` | ~8M / ~5M | `struct` | WAL frames are fixed-format (`uint32 len + uint32 crc32 + payload`). `struct.pack` handles this in one call. | Binary packing of WAL frame headers and RDB snapshot headers. |
| **8** | `prometheus_client` / `statsd` | ~5M | Native counters + `time.perf_counter` | We only need counters, rates, and percentiles — a full metrics library adds an HTTP exporter we don't need. | Real-time ops counter, cmds/sec tracker, p50/p95/p99 latency calculation. |
| **9** | `pytest` / `pytest-asyncio` | ~35M | `unittest` | `unittest` supports subtests, setUp/tearDown, and assertion methods. We don't need fixtures or plugins. | 33-test suite covering RESP protocol, data models, pub/sub, transactions, durability, and HTTP. |
| **10** | `click` / `typer` | ~25M / ~4M | `argparse` | `argparse` handles flags, types, defaults, and help text. We don't need subcommands or shell completion. | CLI flags: `--port`, `--http-port`, `--bench`, `--bench-clients`, `--test`, `--data-dir`. |
| **11** | `sqlite3` / `tinydb` / `rocksdb` | — | `dict` + `set` + `deque` + Binary WAL | The storage engine *is* the project. Wrapping SQLite would defeat the purpose of Track D. | Multi-model in-memory engine with 16 namespaces, atomicity, and crash-safe WAL replay. |
| **12** | `celery` / `rq` | ~7M | `threading.Thread` + `threading.Lock` | Background snapshots and benchmarks need threads, not a distributed task queue. | Async `BGSAVE` and multi-threaded benchmark workload execution. |
| **13** | `chart.js` / `d3.js` / CDN libs | ~4M | HTML5 2D Canvas API + Vanilla JS | Any CDN `<script>` tag is an external dependency. Canvas API provides everything needed for line charts. | Self-contained time-series visualization with bezier splines, grid, and hover tooltips. |
| **14** | `fnmatch2` / `glob` | ~1M | `fnmatch.fnmatch` | `fnmatch` is in the stdlib and handles Unix-shell wildcards (`*`, `?`, `[seq]`) which is exactly what Redis KEYS and PSUBSCRIBE need. | Wildcard pattern matching for `KEYS <pattern>` and pub/sub pattern subscriptions. |

> **Total estimated weekly downloads replaced:** ~300M+ across all 14 substitutions.

---

## 🔬 Architectural Deep-Dive into Key Stdlib Replacements

### 1. Networking: `socket` + `selectors` instead of `asyncio` / `redis-server`
To maximize execution predictability and prevent event loop blocking, VortexDB utilizes `selectors.DefaultSelector()` (which maps to `epoll` on Linux, `kqueue` on macOS, and `select` on Windows).
- Incoming TCP packets are buffered in a per-session `bytearray`.
- Once a complete RESP frame is detected, it is dispatched to the engine.
- Responses are streamed using opportunistic non-blocking socket writes, falling back to an event-driven `EVENT_WRITE` output queue when network buffers are full.

### 2. Time-Series Subsystem: `bisect` + `deque` instead of `pandas` / `numpy`
Instead of heavy third-party data science dependencies:
- Data points are appended to paired `deque` circular buffers (`timestamps` and `values`).
- Query ranges (`TS.RANGE key from_ts to_ts`) execute in $O(\log N)$ time using standard library `bisect.bisect_left` and `bisect.bisect_right` on the sorted timestamp buffer.
- Windowed aggregations partition points into temporal buckets and compute statistical metrics natively.

### 3. Durability: `struct` + `zlib.crc32` instead of `msgpack` / `protobuf`
Every mutating command (`SET`, `HSET`, `LPUSH`, `TS.ADD`, etc.) is serialized into a binary WAL frame:
```
+--------------------+--------------------+--------------------------------+
| Length (4B, uint)  |  CRC32 (4B, uint)  | RESP Array Payload (Length B)  |
+--------------------+--------------------+--------------------------------+
```
On boot, `WALEngine.replay` validates the CRC32 of each binary chunk. If trailing bytes are corrupt (e.g. from an abrupt power failure), the engine truncates the damaged record cleanly to guarantee zero state corruption.

### 4. Embedded Web UI: `http.server` + HTML5 Canvas instead of `React` / `FastAPI` / `Chart.js`
The Web Studio dashboard is a self-contained single-page application embedded directly within `vortexdb.py`.
- **Zero Internet Requirement:** Completely offline capable with 0 external CDN `<script>` or `<link>` tags.
- **HTML5 Canvas Visualizer:** Direct 2D canvas drawing with dynamic gradients, axes, and interactive hover tooltips.
- **REST & Polling Loop:** Polling `/api/stats` and `/api/keys` every 2 seconds via standard `fetch()`.

---

## 🎯 AST Static Analysis Proof

Static verification can be validated at any time using `verify_build.py`:

```bash
$ python verify_build.py
=======================================================
  VORTEXDB ZERO-DEPENDENCY & REPRODUCIBILITY PROOF
=======================================================

  [+] pyproject.toml: Runtime dependencies manifest is completely empty.
  [+] AST Static Analysis: 100% of imported modules belong to Python Standard Library.
  [+] Bytecode Compilation: All Python source files compiled with 0 errors.
  [+] SHA-256 Digest (vortexdb.py): 0e5aaeaa4fb4bedd2d17ab5aabe292a3b9aff88fdff9268a77d9d2edda3f1b39

-------------------------------------------------------
  [PASSED] STATUS: 100% ZERO RUNTIME DEPENDENCIES
  [PASSED] REPRODUCIBLE BUILD PROOF GENERATED SUCCESSFULLY
=======================================================
```

---

## 🛡️ Package Killer Bonus

VortexDB cleanly reimplements the functionality of several packages people actually install:

### 1. `redis-py` (~12M weekly downloads) → `socket` + `selectors`
**What we kill:** The standard Python Redis client library. VortexDB doesn't just replace the client — it replaces the *server itself*. Any existing `redis-py` client can connect to VortexDB on port 6379 and issue commands without modification.

**Coverage:** `PING`, `SET`/`GET`/`MSET`/`MGET`, `DEL`, `EXISTS`, `TYPE`, `KEYS`, `EXPIRE`/`TTL`/`PEXPIRE`/`PTTL`, `INCR`/`DECR`/`INCRBY`/`DECRBY`, `HSET`/`HGET`/`HGETALL`/`HDEL`/`HEXISTS`/`HLEN`/`HKEYS`/`HVALS`, `LPUSH`/`RPUSH`/`LPOP`/`RPOP`/`LRANGE`/`LLEN`, `SADD`/`SMEMBERS`/`SREM`/`SCARD`/`SISMEMBER`/`SINTER`/`SUNION`/`SDIFF`, `SUBSCRIBE`/`UNSUBSCRIBE`/`PSUBSCRIBE`/`PUNSUBSCRIBE`/`PUBLISH`, `MULTI`/`EXEC`/`DISCARD`, `SELECT`, `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `SAVE`/`BGSAVE`/`LASTSAVE`/`BGREWRITEAOF`, `INFO`, `CLIENT LIST`, `COMMAND COUNT`.

**What's missing vs. full Redis:** `WATCH`, streams, Lua scripting, clustering, ACLs, sorted sets (`ZSET`). We're honest about these gaps.

### 2. `Flask` (~30M weekly) / `FastAPI` (~8M weekly) → `http.server.ThreadingHTTPServer`
**What we kill:** The web framework. VortexDB's embedded HTTP server serves a full REST API and single-page dashboard with zero framework dependencies.

**Coverage:** GET/POST routing, JSON responses, URL query parameter parsing, static HTML serving, CORS-free same-origin API.

**What's missing:** Middleware, decorators, async request handling, WebSocket. We use `http.server` which Python's docs say is not production-grade — we say so in our README.

### 3. `Chart.js` / `D3.js` (~4M weekly) → HTML5 Canvas API
**What we kill:** The charting library. VortexDB's Web Studio renders time-series line charts with smooth bezier curves, gradient fills, grid axes, and hover tooltips using only the browser's native Canvas 2D API.

**What's missing:** Animations, zoom/pan, multiple chart types. But for a database dashboard, line charts with tooltips are sufficient.

---

## 🔍 Where the Standard Library Made It Harder

Honesty about what hurt:

1. **No async HTTP server**: `http.server` is synchronous and thread-per-request. We'd normally use `uvicorn` (ASGI) for non-blocking I/O. Workaround: `ThreadingHTTPServer` with a thread per connection — works for a dashboard, wouldn't scale for an API gateway.

2. **No binary serialization format**: `struct.pack` works but requires manual format strings (`'>II'`, `'>HQI'`) for every frame type. `msgpack` or `protobuf` would give us schema evolution and self-describing formats. We chose simplicity over flexibility.

3. **No connection pooling for benchmarks**: `urllib.request` has no pooling. For the benchmark client, we used raw `socket` with manual connection management.

4. **No colored terminal output library**: We used raw ANSI escape codes (`\033[32m`) instead of `colorama` or `rich`. This works on modern terminals but may render incorrectly on older Windows `cmd.exe` (PowerShell and Windows Terminal are fine).

5. **No TOML writer**: Python's `tomllib` (3.11+) is read-only. We couldn't auto-generate `.zero-dep.toml` from code. Had to write it by hand.

6. **`selectors` vs. `asyncio`**: We chose `selectors` over `asyncio` for the RESP server because it gives explicit control over the event loop and avoids the complexity of coroutine-based networking. The trade-off is more boilerplate for buffer management.

---

## 📊 Dev-Only Tools Disclosure

No dev-only dependencies were used. The test suite runs on `unittest` (Python stdlib). The linter runs on `ast` (Python stdlib). The build runner uses `subprocess` (Python stdlib). Everything is zero-dependency, including the tooling.
