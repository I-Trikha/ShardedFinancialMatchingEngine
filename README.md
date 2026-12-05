# ⚡ NexusCore v2.0

> A thread-pinned, sharded C++20 financial matching engine with an embedded HTTP/JSON server and a live interactive trading terminal.

**NexusCore** is a low-latency stock exchange simulator built around a **mutex-free, per-core sharded C++20 order matching engine** and a **browser-based trading dashboard** (`index.html`). You can run it as a standalone C++ throughput benchmark, start the embedded exchange server to trade against the live C++ engine in your browser, or open `index.html` directly offline using its built-in JavaScript Price-Time Priority engine.

---

## Table of Contents

- [How It Works](#how-it-works)
- [Architecture](#architecture)
- [Core Features](#core-features)
- [Frontend Trading Terminal](#frontend-trading-terminal)
- [Data Structures & Complexity](#data-structures--complexity)
- [Quick Start](#quick-start)
- [HTTP / JSON API](#http--json-api)
- [Project Structure](#project-structure)
- [Author & License](#author--license)

---

## How It Works

Electronic exchanges match incoming buy and sell orders using **Price-Time Priority (FIFO)**:

1. **Best Price First:** Aggressive **Buy** orders match against the lowest resting **Ask** prices; aggressive **Sell** orders match against the highest resting **Bid** prices.
2. **Earliest Order First (FIFO):** Orders at the same price level sit in a doubly-linked list (`std::list<Order*>`) and execute strictly in arrival order.
3. **Partial Fills & Resting Remainder:** If an incoming limit order only fills partially, the remaining shares rest at the tail of that price level (unless governed by `IOC` or `FOK`).
4. **Thread-Pinned Sharding:** Every ticker (`AAPL`, `TSLA`, `MSFT`, `NVDA`, `AMZN`) is assigned to a single dedicated `ShardWorker` thread. Because only that thread ever reads or mutates that ticker's `OrderBookShard`, **zero book mutexes** are required on the matching hot path and per-ticker execution order is 100% deterministic.

---

## Architecture

```text
                        Incoming Orders (CLI / Simulator / HTTP POST)
                                              │
                                              ▼
                                    CentralExchange Gateway
                             (routes ticker ──▶ pinned ShardWorker)
                                              │
             ┌────────────────────────────────┼────────────────────────────────┐
             ▼                                ▼                                ▼
      ShardWorker #0                   ShardWorker #1                   ShardWorker #N
  (Double-buffered batch           (Double-buffered batch           (Double-buffered batch
     inbound queue)                   inbound queue)                   inbound queue)
             │                                │                                │
             ▼                                ▼                                ▼
   Thread-Local ArenaPool           Thread-Local ArenaPool           Thread-Local ArenaPool
  (O(1) slab, 48B Order)           (O(1) slab, 48B Order)           (O(1) slab, 48B Order)
             │                                │                                │
             ▼                                ▼                                ▼
  OrderBookShard ("AAPL")          OrderBookShard ("TSLA")          OrderBookShard ("MSFT")
  (Mutex-free Price-Time)          (Mutex-free Price-Time)          (Mutex-free Price-Time)
             │                                │                                │
             └────────────────────────────────┼────────────────────────────────┘
                                              ▼
                          HttpServer (POSIX HTTP/1.1 + JSON API :8080)
                                              │
                                              ▼
                          Web Trading Terminal (index.html / Canvas)
```

---

## Core Features

### Engine & Memory Design (`C++20`)
- **Zero-Lock Matching Path:** Each `OrderBookShard` is single-writer owned by its `ShardWorker` thread.
- **Double-Buffered Batch Queue:** `ShardWorker` swaps inbound order vectors under a single lock acquisition and processes entire batches lock-free.
- **Thread-Local `ArenaPool<Order>`:** Heap-backed, cache-aligned 48-byte `Order` slab per worker with O(1) bump-pointer initialization and O(1) freelist recycling.
- **Fixed-Point Tick Pricing:** Prices are stored as `uint64_t` ticks (`100` ticks = `$1.00`, 1-cent precision) to avoid floating-point comparison issues in price-level maps.

### Institutional Order Semantics
- **Order Types:** `Limit`, `Market`, `Cancel`, `Modify`, `StopMarket`, and `StopLimit`.
- **Priority-Preserving Modify:** Reducing quantity at the same price updates in place and **preserves FIFO time priority**; changing price or increasing quantity re-queues at the tail.
- **Time-In-Force (`TIF`):**
  - `GTC` — Good-Til-Cancelled (unfilled remainder rests on the book).
  - `IOC` — Immediate-or-Cancel (fills what is available immediately, discards rest).
  - `FOK` — Fill-or-Kill (pre-checks crossable liquidity; rejects atomically if full quantity cannot be filled).
  - `PostOnly` — Maker-Only (rejects immediately if the order would cross the spread).
- **Self-Trade Prevention (`STP`):** Optional `trader_id` matching guards with `None`, `CancelNewest`, `CancelOldest`, and `CancelBoth`.
- **Cascading Stop Triggers:** Armed `StopMarket` and `StopLimit` orders trigger iteratively whenever executed trades cross their `stop_price`.

### Observability & Telemetry
- **O(1) Log-Linear Latency Histogram:** 128-bucket `std::bit_width` histogram tracking `min`, `avg`, `p50`, `p95`, `p99`, `p99.9`, and `max` nanosecond latencies per shard and across the entire exchange.
- **Zero-Dependency HTTP/JSON Server:** Built directly on POSIX sockets (`poll` + `socket`), requiring no third-party libraries.

---

## Frontend Trading Terminal

Yes — NexusCore includes a self-contained web frontend in **`index.html`**. It runs seamlessly in two modes:

1. **Connected C++20 Mode (`C++20 LIVE`):** Started via `make serve`. Every order, cancel, modify, and burst from the UI is executed by the multi-threaded C++ engine and polled from `/api/state`.
2. **Offline Standalone Mode (`LOCAL JS SIM`):** Open `index.html` directly in any browser (`file://`) without running the C++ server; it automatically falls back to a built-in JavaScript Price-Time Priority engine.

**Dashboard Panels:**
- **Ticker Strip:** Live price, `%` change, volume, sparkline, and assigned `Core #` shard badge for `AAPL`, `TSLA`, `MSFT`, `NVDA`, `AMZN`.
- **L2 Order Book:** Top 10 ask/bid levels with cumulative volume, order counts, bid/ask book imbalance meter, and click-to-quote price fill.
- **Market Depth & Price Action Charts:** Interactive cumulative depth step-chart (hover for exact price & depth tooltip) and rolling price trend chart.
- **Order Entry:** Supports `Buy`/`Sell`, `Limit`/`Market`/`Stop-Limit`/`Stop-Market`/`Modify`/`Cancel`, `TIF` (`GTC`/`IOC`/`FOK`/`PostOnly`), `Trader ID`, and `STP` mode.
- **Open Orders & Trade Feed:** Live resting & stop orders blotter with 1-click **Mod** and **Cancel (`X`)** buttons, live fills feed, latency percentile audit, `+5k Burst` stress button, sim speed controls, and Dark/Light theme toggle.

---

## Data Structures & Complexity

| Operation | Complexity | Implementation |
|---|---|---|
| Best Bid / Best Ask | `O(1)` | `begin()` of `std::map` (Bids descending, Asks ascending) |
| Insert Resting Limit | `O(log P)` | `P` = distinct active price levels |
| Cancel Order | `O(1)` avg | `unordered_map<order_id, list::iterator>` (`O(log P)` only if level empties) |
| In-Place Qty Reduction | `O(1)` avg | Direct pointer update preserving FIFO queue slot |
| Sweep `k` Levels / `m` Orders | `O(k + m)` | Direct front-of-queue consumption |
| Record Latency Sample | `O(1)` | Fixed 128-bucket log-linear histogram |

---

## Quick Start

**Requirements:** A C++20 compiler (`clang++` or `g++`) and `make` (no external libraries required).

### 1. Run Unit & Concurrency Tests
```bash
make test
```
Runs all 6 test suites in `tests/test_engine.cpp` (ArenaPool, Price-Time Priority & partial fills, O(1) Cancel & priority-preserving Modify, `IOC`/`FOK`/`PostOnly`, Stop triggers & STP, and multi-threaded FIFO determinism).

### 2. Run the Multi-Phase C++ Benchmark
```bash
make bench
# or with custom thread count:
./nexuscore --bench --threads 4
```
Seeds 80,000 resting orders, warms up caches, injects 200,000 crossing/market orders, runs a cancel & modify storm, showcases institutional order rejections/triggers, and prints per-shard latency percentiles.

### 3. Start the Live Server + Web Dashboard
```bash
make serve
# or specify port and worker threads:
./nexuscore --serve 8080 --threads 4
```
Then open **http://localhost:8080** in your browser. Press `Ctrl+C` to stop cleanly.

---

## HTTP / JSON API

| Endpoint | Method | Description |
|---|---|---|
| `/` | `GET` | Serves `index.html` trading dashboard |
| `/api/state?ticker=AAPL` | `GET` | L2 depth, ticker strip, open orders, recent trades, pool & latency metrics |
| `/api/order` | `POST` | Submit `Limit`, `Market`, `StopLimit`, `StopMarket`, `Modify`, or `Cancel` |
| `/api/sim` | `POST` | Pause/resume simulator or adjust tick speed (`{"running":true,"tick_ms":250}`) |
| `/api/burst` | `POST` | Inject an order burst (`{"ticker":"AAPL","count":5000}`) and return throughput |
| `/api/reset` | `POST` | Reset and re-seed all order books |

Example order submission via `curl`:
```bash
curl -X POST http://localhost:8080/api/order \
  -H 'Content-Type: application/json' \
  -d '{"ticker":"AAPL","side":"Buy","type":"Limit","tif":"GTC","price":150.25,"quantity":25,"trader_id":9001}'
```

---

## Project Structure

```text
ShardedFinancialMatchingEngine/
├── .gitignore                  # Excludes build/, compiled binaries, and OS/editor files
├── Makefile                    # Build, test, bench, serve, and clean targets
├── nexuscore.cpp               # CLI entry point (--bench / --serve / --threads)
├── index.html                  # Standalone & live-connected web trading terminal
├── README.md                   # Project documentation
├── include/
│   ├── types.hpp               # Fixed-point pricing, Order (48B), OrderRequest, snapshots
│   ├── arena_pool.hpp          # Thread-local aligned O(1) memory slab
│   ├── latency_histogram.hpp   # O(1) log-linear percentile histogram
│   ├── order_book_shard.hpp    # Mutex-free Price-Time Priority order book shard
│   ├── shard_worker.hpp        # Pinned worker thread + double-buffered batch queue
│   ├── exchange.hpp            # CentralExchange gateway & cross-shard aggregation
│   ├── market_simulator.hpp    # Background market simulator & burst generator
│   └── http_server.hpp         # Zero-dependency POSIX HTTP/1.1 + JSON server
└── tests/
    └── test_engine.cpp         # Unit & multi-threaded determinism test suite
```

---

## Author & License

**Ishan Trikha**  
B.Tech Mechanical Engineering, Indian Institute of Technology Kanpur

Licensed under the **MIT License**.
