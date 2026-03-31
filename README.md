# FlexQL

High-performance in-memory SQL database with WAL persistence, implemented in C++17.

## Design Document

See `DESIGN.md` for the full design document, including:

- **How the data is stored**
- **Indexing method**
- **Caching strategy**
- **Handling of expiration timestamps**
- **Multithreading design**
- **Additional design decisions / trade-offs**

## Quick Start

```bash
bash compile.sh

# Terminal 1
./server

# Terminal 2
./benchmark --unit-test       # run correctness tests
./benchmark 10000000          # run 10M row benchmark
./flexql-client               # interactive REPL
```

## Compilation and Execution Instructions

### Requirements

- Linux
- `g++` with C++17 support
- No external libraries

### Build

```bash
bash compile.sh
```

This produces:

- `./server`
- `./benchmark`
- `./flexql-client`

### Run the server

```bash
./server
```

The server listens on:

- TCP port `9000`
- UNIX domain socket `/tmp/flexql.sock` (used automatically by the client when connecting to `127.0.0.1`/`localhost`)

### Run correctness tests

```bash
./benchmark --unit-test
```

### Run large dataset benchmark

```bash
./benchmark 1000000           # 1M rows
./benchmark 10000000          # 10M rows
```

### Run the interactive REPL

```bash
./flexql-client 127.0.0.1 9000
```

## Features
- CREATE TABLE, INSERT (batch), SELECT, DELETE, DROP TABLE
- WHERE with =, !=, <, <=, >, >=
- ORDER BY ASC/DESC
- INNER JOIN (hash join)
- WAL persistence + crash recovery
- UNIX socket for localhost (fast path)
- LFU query cache

## Performance Results (Large Datasets)

FlexQL includes a built-in benchmark program (`benchmark_flexql.cpp`) that measures bulk INSERT throughput using batched INSERT statements (default batch size: 5,000 rows).

The benchmark prints:

- Total rows inserted
- End-to-end elapsed time
- Derived throughput (rows/sec)

The reference results currently documented in `DESIGN.md` are:

- **1,000,000 rows**: ~1.1s, ~926k rows/sec
- **10,000,000 rows**: ~13s, ~760k rows/sec

To reproduce on your machine, start `./server` in one terminal and run `./benchmark <rows>` in another.

## Requirements
- Linux, g++ with C++17
- No external libraries
