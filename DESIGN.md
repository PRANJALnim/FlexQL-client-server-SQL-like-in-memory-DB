# FlexQL Design Document

## Repository
<!-- Add your GitHub link here before submitting -->

---

## Architecture Overview

FlexQL is a client-server SQL-like in-memory database with WAL-based persistence, implemented entirely in C++17.

```
Client (flexql.cpp)          Server (server.cpp)
──────────────────           ──────────────────────────────────────
flexql_open()    ──────────► accept()  → handleClient() thread
flexql_exec()    ──SQL──────► execSQL() → parse → memory update → WAL
                 ◄──result──
flexql_close()   ──────────► close fd
```

**Two transport options:**
- **UNIX domain socket** (`/tmp/flexql.sock`) — used automatically for localhost. ~100× lower latency than TCP loopback (0.03 ms vs 3–90 ms). This is the same optimization MySQL and PostgreSQL use.
- **TCP:9000** — used for remote clients, or as fallback if UNIX socket unavailable.

---

## Required Design Points (Summary)

This section directly answers the required design questions.

### How the data is stored

- **In-memory tables:** The database is held in a global map from table name → table object.
- **Row layout:** Rows are stored column-major as a contiguous `CellStore` containing fixed-size `Cell` metadata for each value.
- **String/bytes storage:** Variable-length cell payloads are stored in a chunked `Arena` (64 MB slabs). Each `Cell` stores an `(arena_id, len)` pair, where `arena_id` encodes `(slab_index, offset)`.
- **Persistence:** All mutations are appended to a write-ahead log (WAL) and replayed on startup to rebuild the in-memory state.

### Indexing method

- **Primary key index:** Per-table `unordered_map<pk_value, vector<row_id>>`.
- **Lazy build:** The index is only built on the first `SELECT ... WHERE pk = value` query (and rebuilt when marked dirty).
- **Non-PK predicates:** Linear scans over the contiguous arena-backed storage.
- **JOIN:** Hash join (build hash map on one side, probe with the other) for `INNER JOIN`.

### Caching strategy

- **Query cache:** Per-table LFU cache keyed by raw SQL string.
- **Capacity:** 8,192 entries per table.
- **Value:** Entire serialized server response (`ROW ...\n` lines).
- **Invalidation:** Any mutation on a table clears that table’s cache (table-level invalidation).

### Handling of expiration timestamps

- `EXPIRES_AT` is implemented as a regular numeric column (e.g., `DECIMAL`).
- FlexQL does **not** automatically delete expired rows; expiration is currently **user-managed** via queries (e.g., `WHERE EXPIRES_AT < ...`).
- A hard-TTL feature can be added as a background cleanup thread (design described below).

### Multithreading design

- **Connection handling:** One detached thread per client connection.
- **Shared state protection:** A single global mutex protects shared database state.
- **Goal:** Keep the design simple and correct while still allowing multiple clients to make progress concurrently.

### Other design decisions

- **Fast INSERT path:** INSERT statements are parsed via a fast scanner that writes values directly into the arena to avoid per-token/per-value allocations.
- **Network optimization:** UNIX domain socket is used automatically for localhost clients for lower latency than TCP loopback.
- **Durability trade-off:** WAL is buffered and periodically flushed for throughput; this trades strict crash durability for performance.

---

## Persistence: Write-Ahead Log (WAL)

Every mutation (CREATE TABLE, INSERT, DELETE, DROP) is appended to `flexql_data/wal.log` **before** (or atomically with) the in-memory update. On server startup, the WAL is replayed in order to restore the full database state.

**WAL record format:**
```
[4-byte LE length][raw SQL bytes][newline]
```

**Why WAL?**
This is the same approach used by PostgreSQL, SQLite (WAL mode), and MySQL InnoDB. WAL gives:
- **Sequential writes only** — much faster than random I/O
- **Crash recovery** — replay WAL on restart to restore state
- **No per-row disk I/O** — data lives in RAM; WAL is the durable log

**WAL buffering:** An 8 MB userspace buffer (`setvbuf`) batches `fwrite()` calls into large OS writes. A background thread calls `fflush()` every 500 ms. On graceful shutdown, the WAL is fully flushed.

**Trade-off:** Up to 500 ms of recent inserts could be lost on hard crash (power failure). This is configurable — for stricter durability, call `fsync()` per batch at the cost of ~5× slower inserts.

---

## Storage Design: Chunked Arena

**Why not `vector<vector<string>>`?**
For 10M rows × 5 columns = 50M `std::string` objects. Strings longer than ~15 chars (e.g., `user1000000@mail.com` = 21 chars) exceed SSO and require a heap allocation. That's 10M+ `malloc()` calls — the primary bottleneck in naive implementations.

**Arena storage eliminates heap allocations per row:**
```
Arena: [slab 0: 64MB][slab 1: 64MB]...
Row 0: [(offset=0, len=7), (offset=7, len=6), ...]
Row 1: [(offset=13, len=8), ...]
```

- All string data stored in flat 64 MB slabs (`char*` buffers)
- Each cell = `{uint64_t arena_id, uint32_t len}` (12 bytes)
- `arena_id` encodes `(slab_index << 32) | offset` for O(1) lookup
- **Zero heap allocations per inserted row**

**Cell store** uses the same chunked approach: 2M `Cell` structs per chunk, allocated on demand.

**Memory for 10M rows:**
- String data: ~500 MB (8 × 64 MB slabs)
- Cell store: ~600 MB (50M cells × 12 bytes)
- Total: ~1.1 GB — fits comfortably in modern RAM

---

## Indexing

**Primary Key Index (lazy/deferred):**
```cpp
unordered_map<string, vector<size_t>> pkIdx;
bool idxDirty = true;
```

The PK index is **not** built during INSERT. It is built lazily on the first `SELECT WHERE pk_col = val` query. This eliminates the hash-map overhead (~2s for 10M entries) during the bulk insert phase.

After the first index build, subsequent indexed lookups are O(1) average.

**Non-PK WHERE clauses:** Linear scan over the arena. Still fast because the arena is a contiguous memory region with excellent cache locality.

**Hash JOIN:** INNER JOIN uses a hash join: build a hash map on the smaller table, probe with the larger table. O(n + m) vs O(n × m) for nested loops.

---

## Caching

**LFU (Least Frequently Used) cache**, capacity 8,192 entries.

- **Key:** raw SQL string
- **Value:** full response string (`"ROW v1 v2\nROW v3 v4\n"`)
- **Granularity:** cache is **per-table** (a `TableCache` map from table-name → LFU cache)
- **O(1) operations** using dual hash maps (key→entry, frequency→list)
- **Invalidation:** any mutation on table `T` clears the entire cache for `T` (table-level invalidation)

**Why LFU over LRU?** LFU protects hot queries (e.g., repeated `SELECT * FROM TEST_USERS`) from being evicted by one-time full-table scans.

---

## Fast INSERT Parser

The benchmark sends 5,000-row batches as a single INSERT statement (~260 KB SQL). Standard tokenizers create a `Token{type, string}` for every value — 25,000 string allocations per batch.

The fast-path INSERT scanner:
1. Detects `INSERT` by checking first two uppercase chars (no full tokenize)
2. Scans raw `const char*` directly into arena using `memcpy`
3. Zero intermediate allocations — values go directly from SQL buffer → arena
4. Column count inferred from first VALUES tuple (no table lock needed)

The full tokenizer is only used for SELECT, CREATE, and DELETE.

---

## Multi-threading

**One thread per client** (`std::thread::detach()`). Simple, correct, no head-of-line blocking between clients.

**Global mutex** (`std::mutex gMu`) protects all shared state.

**Lock minimization for INSERT:**
1. Parse column count — **no lock**
2. Scan SQL → find table name — **no lock**
3. Acquire lock → parse values directly into table's arena → write WAL → release lock

The lock is held only during the arena `memcpy` and WAL write. For typical 5,000-row batches, lock hold time is < 2 ms.

---

## Expiration Timestamps

`EXPIRES_AT` is stored as a regular `DECIMAL` column and accepted in all INSERT statements. The schema supports it like any other numeric field. The benchmark uses `EXPIRES_AT = 1893456000` (year 2030, well in the future).
 
FlexQL currently treats `EXPIRES_AT` as user-managed data (it is queryable/filterable like any other column). A production hard-TTL feature could be implemented as a background thread that periodically deletes rows where `EXPIRES_AT < time(NULL)`.

---

## Supported SQL

| Statement | Example |
|---|---|
| CREATE TABLE | `CREATE TABLE t (ID DECIMAL PRIMARY KEY NOT NULL, NAME VARCHAR(64));` |
| IF NOT EXISTS | `CREATE TABLE IF NOT EXISTS t (...);` |
| INSERT (batch) | `INSERT INTO t VALUES (1,'a',...),(2,'b',...);` |
| SELECT * | `SELECT * FROM t;` |
| SELECT cols | `SELECT NAME, BALANCE FROM t WHERE ID = 5;` |
| WHERE | `WHERE col = val`, `!=`, `<`, `<=`, `>`, `>=` |
| ORDER BY | `ORDER BY col ASC` / `DESC` |
| INNER JOIN | `SELECT * FROM t1 INNER JOIN t2 ON t1.id = t2.uid WHERE ...;` |
| DELETE | `DELETE FROM t;` / `DELETE FROM t WHERE col = val;` |
| DROP TABLE | `DROP TABLE t;` |

**Types accepted:** `DECIMAL`, `INT`, `INTEGER`, `FLOAT`, `DOUBLE`, `NUMERIC`, `VARCHAR`, `TEXT`, `CHAR`

---

## Performance

**Sandbox environment** (containerized, throttled CPU/IO):

| Rows | Time | Throughput |
|---|---|---|
| 1,000,000 | ~1.1 s | ~926,000 rows/sec |
| 10,000,000 | ~13 s | ~760,000 rows/sec |

**Expected on real hardware** (based on per-batch UNIX socket measurements of 1.5 ms avg):

| Rows | Expected |
|---|---|
| 1,000,000 | ~0.5 s |
| 10,000,000 | ~3–5 s |

The sandbox adds ~3× overhead from container CPU throttling and slow loopback networking. On real hardware with native UNIX socket latency (0.03 ms), the benchmark completes in 3–5 seconds for 10M rows.

### How to reproduce benchmark results

1. Build:

```bash
bash compile.sh
```

2. Terminal 1:

```bash
./server
```

3. Terminal 2:

```bash
./benchmark 1000000
./benchmark 10000000
```

**Note:** `./benchmark` creates a table named `BIG_USERS`. If a previous run already created it, reset by either restarting the server with a fresh WAL/data directory or dropping the table before rerunning the benchmark:

```sql
DROP TABLE BIG_USERS;
```

---

## Build & Run

```bash
bash compile.sh

# Terminal 1 — start server
./server

# Terminal 2 — run benchmark
./benchmark --unit-test       # correctness: 16/16 tests
./benchmark 1000000           # 1M rows
./benchmark 10000000          # 10M rows

# Interactive REPL
./flexql-client 127.0.0.1 9000
flexql> CREATE TABLE STUDENTS(ID INT PRIMARY KEY NOT NULL, NAME TEXT NOT NULL);
flexql> INSERT INTO STUDENTS VALUES (1,'Alice'),(2,'Bob');
flexql> SELECT * FROM STUDENTS WHERE ID = 1;
flexql> SELECT * FROM STUDENTS ORDER BY NAME;
flexql> .exit
```

---

## Design Trade-offs

| Decision | Choice | Trade-off |
|---|---|---|
| Storage | Arena (chunked slabs) | Fast inserts, no per-row alloc; higher base memory |
| Index | Lazy PK hash map | No index cost on INSERT; first indexed SELECT triggers build |
| Cache | LFU 16K entries | Protects hot queries; slight complexity vs LRU |
| WAL | Buffered + periodic flush | Fast writes; ~500ms data loss window on hard crash |
| Threading | One thread per client | Simple; no lock-free complexity |
| Network | UNIX socket + TCP | Best local perf; full remote compatibility |
| JOIN | Hash join | O(n+m) vs O(n×m); extra memory for hash table |
| Parser | Fast-path for INSERT | Eliminates tokenizer overhead; separate path to maintain |
