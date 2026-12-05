#include "include/exchange.hpp"
#include "include/http_server.hpp"
#include "include/market_simulator.hpp"
#include "include/types.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

using namespace nexus;

namespace {

std::atomic<bool> g_stop_server{false};

void handle_sigint(int) {
    g_stop_server.store(true, std::memory_order_release);
}

void print_usage(const char* prog) {
    std::cout
        << "NexusCore v2.0 — Sharded Low-Latency Matching Engine\n\n"
        << "Usage:\n"
        << "  " << prog << " --bench [--threads N]       Run multi-phase engine benchmark (default)\n"
        << "  " << prog << " --serve [port] [--threads N] Start live HTTP/JSON server + trading UI (default port 8080)\n"
        << "  " << prog << " --help                       Show this help message\n";
}

void print_shard_table(const CentralExchange::ExchangeAggregate& agg) {
    std::cout
        << "  Ticker  Core    Processed   Trades    Cancelled  Modified  Rejected"
        << "   Avg(ns)   p50(ns)   p99(ns)  Max(ns)     Bid / Ask     Live\n"
        << "  ────────────────────────────────────────────────────────────────────"
        << "─────────────────────────────────────────────────────────────────\n";

    for (const auto& m : agg.shards) {
        std::cout
            << "  " << std::left << std::setw(6) << m.ticker
            << "  #" << std::setw(4) << m.worker_id
            << std::right
            << std::setw(10) << m.processed
            << std::setw(9)  << m.trades
            << std::setw(11) << m.cancelled
            << std::setw(10) << m.modified
            << std::setw(10) << m.rejected
            << std::setw(10) << m.latency.avg_ns
            << std::setw(10) << m.latency.p50_ns
            << std::setw(10) << m.latency.p99_ns
            << std::setw(9)  << m.latency.max_ns
            << "   " << std::setw(6) << std::fixed << std::setprecision(2) << from_ticks(m.best_bid)
            << " / " << std::setw(6) << from_ticks(m.best_ask)
            << std::setw(9)  << m.live_orders << "\n";
    }
}

int run_benchmark(size_t threads) {
    std::cout << "╔══════════════════════════════════════════════════════════════════╗\n"
              << "║   NexusCore v2.0 — Thread-Pinned Sharded Matching Engine        ║\n"
              << "╚══════════════════════════════════════════════════════════════════╝\n\n";

    constexpr size_t POOL_PER_WORKER = 300'000;
    CentralExchange exchange(threads, POOL_PER_WORKER);

    const std::vector<TickerSpec> specs = {
        {"AAPL", to_ticks(150.00)},
        {"TSLA", to_ticks(700.00)},
        {"MSFT", to_ticks(300.00)},
        {"NVDA", to_ticks(125.00)}
    };
    for (const auto& s : specs) {
        const size_t core = exchange.register_asset(s.symbol, s.base_price_ticks);
        std::cout << "[+] Registered " << std::setw(4) << std::left << s.symbol
                  << " -> ShardWorker #" << core << " (mutex-free book)\n";
    }
    std::cout << std::right;
    std::cout << "[+] Worker threads : " << exchange.worker_count() << "\n";
    std::cout << "[+] Arena capacity : " << (exchange.worker_count() * POOL_PER_WORKER)
              << " orders (" << (exchange.worker_count() * POOL_PER_WORKER * sizeof(Order) / 1024 / 1024)
              << " MB, thread-local slabs)\n\n";

    // Phase 1: Seed resting liquidity
    std::cout << "[Phase 1] Seeding 80,000 resting limit orders across 4 shards...\n";
    constexpr uint32_t SEED_PER_SIDE = 10'000;
    uint64_t next_id = 1;
    for (uint32_t i = 0; i < SEED_PER_SIDE; ++i) {
        for (const auto& s : specs) {
            const uint64_t bid_px = s.base_price_ticks - 100 - (i % 5) * 25;
            const uint64_t ask_px = s.base_price_ticks + 100 + (i % 5) * 25;
            exchange.submit_order({
                next_id++, 10, s.symbol, OrderType::Limit, TimeInForce::GTC,
                StpMode::None, bid_px, 0, 10, Side::Buy
            });
            exchange.submit_order({
                next_id++, 20, s.symbol, OrderType::Limit, TimeInForce::GTC,
                StpMode::None, ask_px, 0, 10, Side::Sell
            });
        }
    }
    exchange.drain();
    std::cout << "    Resting order books populated.\n\n";

    // Phase 2: Warmup
    std::cout << "[Phase 2] Engine warmup (untimed)...\n";
    for (uint32_t i = 0; i < 1'000; ++i) {
        exchange.submit_order({
            next_id++, 30, "AAPL", OrderType::Limit, TimeInForce::IOC,
            StpMode::None, to_ticks(152.00), 0, 2, Side::Buy
        });
        exchange.submit_order({
            next_id++, 31, "TSLA", OrderType::Limit, TimeInForce::IOC,
            StpMode::None, to_ticks(698.00), 0, 2, Side::Sell
        });
    }
    exchange.drain();
    std::cout << "    Warmup complete.\n\n";

    // Phase 3: High-throughput crossing order stream (pre-allocated batch)
    constexpr uint32_t AGGR_ROUNDS = 50'000;
    std::vector<OrderRequest> stream;
    stream.reserve(AGGR_ROUNDS * 4);
    for (uint32_t i = 0; i < AGGR_ROUNDS; ++i) {
        // Qty=1..2 keeps both bid and ask liquidity alive across all 4 shards
        stream.push_back({next_id++, 40, "AAPL", OrderType::Limit,  TimeInForce::GTC, StpMode::None, to_ticks(155.00), 0, 1, Side::Buy});
        stream.push_back({next_id++, 41, "TSLA", OrderType::Limit,  TimeInForce::GTC, StpMode::None, to_ticks(695.00), 0, 1, Side::Sell});
        stream.push_back({next_id++, 42, "MSFT", OrderType::Market, TimeInForce::IOC, StpMode::None, 0, 0, 1, Side::Buy});
        stream.push_back({next_id++, 43, "NVDA", OrderType::Limit,  TimeInForce::GTC, StpMode::None, to_ticks(128.00), 0, 1, Side::Buy});
    }

    std::cout << "[Phase 3] Injecting " << stream.size() << " crossing & market orders...\n";
    const auto t0 = std::chrono::steady_clock::now();
    for (auto& req : stream) {
        exchange.submit_order(std::move(req));
    }
    exchange.drain();
    const auto t1 = std::chrono::steady_clock::now();
    const double wall_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();

    std::cout << "    Completed in " << std::fixed << std::setprecision(2) << wall_ms << " ms\n"
              << "    Wall-clock throughput: "
              << static_cast<uint64_t>(stream.size() / (wall_ms / 1000.0)) << " orders/sec\n\n";

    // Phase 4: Cancel & Modify storm on remaining resting orders
    std::cout << "[Phase 4] Cancel & Modify storm (8,000 O(1) cancels + in-place qty reductions)...\n";
    for (uint32_t i = 0; i < 2'000; ++i) {
        // Cancel resting MSFT bids (IDs 5, 13, 21, ...)
        exchange.submit_order({static_cast<uint64_t>(i * 8 + 5), 0, "MSFT", OrderType::Cancel, TimeInForce::GTC, StpMode::None, 0, 0, 0, Side::Buy});
        // Cancel resting NVDA bids (IDs 7, 15, 23, ...)
        exchange.submit_order({static_cast<uint64_t>(i * 8 + 7), 0, "NVDA", OrderType::Cancel, TimeInForce::GTC, StpMode::None, 0, 0, 0, Side::Buy});
        // In-place qty modify on resting AAPL bids (IDs 1, 9, 17, ...)
        exchange.submit_order({static_cast<uint64_t>(i * 8 + 1), 0, "AAPL", OrderType::Modify, TimeInForce::GTC, StpMode::None, 0, 0, 4, Side::Buy});
        // In-place qty modify on resting TSLA asks (IDs 4, 12, 20, ...)
        exchange.submit_order({static_cast<uint64_t>(i * 8 + 4), 0, "TSLA", OrderType::Modify, TimeInForce::GTC, StpMode::None, 0, 0, 4, Side::Sell});
    }
    exchange.drain();
    std::cout << "    Cancellations & in-place modifications processed.\n\n";

    // Phase 5: Institutional Feature Showcase (FOK, PostOnly, Stop-Limit, STP)
    std::cout << "[Phase 5] Institutional Order Semantics Showcase...\n";
    auto post_only_rej = exchange.submit_order_sync({
        next_id++, 99, "AAPL", OrderType::Limit, TimeInForce::PostOnly,
        StpMode::None, to_ticks(200.00), 0, 10, Side::Buy
    });
    std::cout << "    PostOnly crossing spread -> accepted=" << (post_only_rej.accepted ? "true" : "false")
              << " reason=" << to_string(post_only_rej.reject_reason) << "\n";

    auto fok_rej = exchange.submit_order_sync({
        next_id++, 99, "AAPL", OrderType::Limit, TimeInForce::FOK,
        StpMode::None, to_ticks(155.00), 0, 500'000, Side::Buy
    });
    std::cout << "    FOK oversized order      -> accepted=" << (fok_rej.accepted ? "true" : "false")
              << " reason=" << to_string(fok_rej.reject_reason) << "\n";

    // Stop-Limit showcase: arm a buy stop at $126.50 on NVDA, then trade at $126.50 to trigger it
    exchange.submit_order_sync({
        next_id++, 88, "NVDA", OrderType::StopLimit, TimeInForce::GTC,
        StpMode::None, to_ticks(127.00), to_ticks(126.50), 5, Side::Buy
    });
    auto trigger_trade = exchange.submit_order_sync({
        next_id++, 89, "NVDA", OrderType::Limit, TimeInForce::GTC,
        StpMode::None, to_ticks(126.50), 0, 2, Side::Buy
    });
    std::cout << "    StopLimit cascade        -> fills=" << trigger_trade.fills.size()
              << " total_filled_qty=" << trigger_trade.filled_qty << "\n";

    // Self-Trade Prevention test: trader 777 posts passive sell inside spread ($126.25), then buys with CancelNewest
    exchange.submit_order_sync({
        next_id++, 777, "NVDA", OrderType::Limit, TimeInForce::PostOnly,
        StpMode::None, to_ticks(126.25), 0, 5, Side::Sell
    });
    auto stp_res = exchange.submit_order_sync({
        next_id++, 777, "NVDA", OrderType::Limit, TimeInForce::GTC,
        StpMode::CancelNewest, to_ticks(126.25), 0, 5, Side::Buy
    });
    std::cout << "    STP (CancelNewest)       -> accepted=" << (stp_res.accepted ? "true" : "false")
              << " reason=" << to_string(stp_res.reject_reason) << "\n\n";

    // Audit Summary
    const auto agg = exchange.get_aggregate_metrics();
    std::cout << "═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════\n"
              << "  ENGINE AUDIT — Per-Shard Telemetry & Latency Percentiles\n"
              << "═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════\n";
    print_shard_table(agg);
    std::cout << "\n  Aggregate: processed=" << agg.total_processed
              << "  trades=" << agg.total_trades
              << "  volume=" << agg.total_volume
              << "  p50=" << agg.latency.p50_ns << "ns"
              << "  p95=" << agg.latency.p95_ns << "ns"
              << "  p99=" << agg.latency.p99_ns << "ns"
              << "  p99.9=" << agg.latency.p999_ns << "ns\n";
    std::cout << "  Arena Pool: " << agg.pool.in_use << " / " << agg.pool.capacity
              << " slots in use (peak " << agg.pool.peak_use << ")\n\n";

    // Show sample fills from AAPL
    const auto sample = exchange.get_recent_trades("AAPL", 5);
    std::cout << "  Recent AAPL Fills (newest first):\n";
    for (const auto& t : sample) {
        std::cout << "    trade#" << t.trade_id
                  << "  aggr=" << t.aggressive_id
                  << "  rest=" << t.resting_id
                  << "  px=$" << std::fixed << std::setprecision(2) << from_ticks(t.fill_price)
                  << "  qty=" << t.fill_quantity << "\n";
    }
    std::cout << "\n";
    return 0;
}

int run_server(uint16_t port, size_t threads) {
    std::signal(SIGINT, handle_sigint);
    std::signal(SIGTERM, handle_sigint);

    CentralExchange exchange(threads, 200'000);
    const std::vector<TickerSpec> specs = {
        {"AAPL", to_ticks(150.00)},
        {"TSLA", to_ticks(700.00)},
        {"MSFT", to_ticks(300.00)},
        {"NVDA", to_ticks(125.00)},
        {"AMZN", to_ticks(185.00)}
    };

    MarketSimulator sim(exchange, specs);
    HttpServer server(exchange, sim, port, "index.html");
    return server.run(g_stop_server) ? 0 : 1;
}

} // namespace

int main(int argc, char* argv[]) {
    bool serve = false;
    uint16_t port = 8080;
    size_t threads = 4;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "--serve") {
            serve = true;
            if (i + 1 < argc && argv[i + 1][0] != '-') {
                port = static_cast<uint16_t>(std::atoi(argv[++i]));
            }
        } else if (arg == "--bench") {
            serve = false;
        } else if (arg == "--threads" && i + 1 < argc) {
            threads = static_cast<size_t>(std::max(1, std::atoi(argv[++i])));
        }
    }

    return serve ? run_server(port, threads) : run_benchmark(threads);
}
