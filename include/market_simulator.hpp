#pragma once

#include "exchange.hpp"
#include "types.hpp"

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <deque>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace nexus {

struct TickerSpec {
    std::string symbol;
    uint64_t    base_price_ticks;
};

// ============================================================================
// REALISTIC MARKET SIMULATOR & PRICE HISTORY TRACKER
//   - Seeds multi-level L2 order books across all registered tickers
//   - Generates realistic market-making quotes, crossing flow, and cancels
//   - Tracks rolling mid/last price history for UI sparklines & charts
//   - Supports on-demand stress bursts for live throughput visualization
// ============================================================================
class MarketSimulator {
private:
    CentralExchange&        exchange_;
    std::vector<TickerSpec> specs_;

    std::atomic<bool>     running_{true};
    std::atomic<int>      tick_ms_{250};
    std::atomic<bool>     stop_flag_{false};
    std::thread           sim_thread_;

    mutable std::mutex mtx_;
    std::unordered_map<std::string, uint64_t>             open_prices_;
    std::unordered_map<std::string, uint64_t>             fair_prices_;
    std::unordered_map<std::string, std::deque<double>>   price_history_;
    std::unordered_map<std::string, std::deque<uint64_t>> live_sim_ids_;

    // Rolling 1-second throughput estimator
    std::atomic<uint64_t> throughput_ops_{0};
    uint64_t              last_total_processed_ = 0;
    std::chrono::steady_clock::time_point last_tput_ts_;

    std::mt19937_64 rng_{0x9E3779B97F4A7C15ULL};

    void record_price(const std::string& sym, uint64_t ticks) {
        if (ticks == 0) return;
        auto& dq = price_history_[sym];
        if (dq.size() >= 80) dq.pop_front();
        dq.push_back(from_ticks(ticks));
    }

    void seed_ticker_locked(const TickerSpec& spec) {
        const uint64_t mid = spec.base_price_ticks;
        open_prices_[spec.symbol] = mid;
        fair_prices_[spec.symbol] = mid;
        price_history_[spec.symbol].clear();
        live_sim_ids_[spec.symbol].clear();

        // Populate initial sparkline history around fair value
        for (int i = 0; i < 40; ++i) {
            const int64_t jitter = static_cast<int64_t>((rng_() % 200)) - 100;
            const uint64_t px = static_cast<uint64_t>(std::max<int64_t>(100, static_cast<int64_t>(mid) + jitter));
            record_price(spec.symbol, px);
        }

        // Seed 12 bid and 12 ask levels with realistic tick spacing ($0.25 - $1.00)
        for (int lvl = 1; lvl <= 12; ++lvl) {
            const uint64_t step = static_cast<uint64_t>(lvl * 25); // $0.25 per level
            const int orders_per_lvl = 2 + static_cast<int>(rng_() % 3);
            for (int k = 0; k < orders_per_lvl; ++k) {
                const uint32_t bqty = 20 + static_cast<uint32_t>(rng_() % 180);
                const uint32_t aqty = 20 + static_cast<uint32_t>(rng_() % 180);

                const uint64_t bid_id = exchange_.alloc_order_id();
                exchange_.submit_order({
                    bid_id, 100 + (rng_() % 5), spec.symbol,
                    OrderType::Limit, TimeInForce::GTC, StpMode::None,
                    (mid > step ? mid - step : 100), 0, bqty, Side::Buy
                });
                live_sim_ids_[spec.symbol].push_back(bid_id);

                const uint64_t ask_id = exchange_.alloc_order_id();
                exchange_.submit_order({
                    ask_id, 200 + (rng_() % 5), spec.symbol,
                    OrderType::Limit, TimeInForce::GTC, StpMode::None,
                    mid + step, 0, aqty, Side::Sell
                });
                live_sim_ids_[spec.symbol].push_back(ask_id);
            }
        }
    }

    void sim_step() {
        std::lock_guard<std::mutex> lock(mtx_);

        for (const auto& spec : specs_) {
            const auto snap = exchange_.get_l2_snapshot(spec.symbol, 4);
            uint64_t fair = fair_prices_[spec.symbol];

            // Random walk fair value by -35..+35 cents
            const int64_t delta = static_cast<int64_t>(rng_() % 71) - 35;
            fair = static_cast<uint64_t>(std::max<int64_t>(500, static_cast<int64_t>(fair) + delta));
            fair_prices_[spec.symbol] = fair;

            const uint64_t bb = snap.best_bid > 0 ? snap.best_bid : (fair - 25);
            const uint64_t ba = snap.best_ask > 0 ? snap.best_ask : (fair + 25);
            const uint64_t mid = (bb + ba) / 2;

            // 1. Submit 3-5 passive/near-touch limit quotes
            const int quotes = 3 + static_cast<int>(rng_() % 3);
            for (int i = 0; i < quotes; ++i) {
                const Side side = (rng_() % 2 == 0) ? Side::Buy : Side::Sell;
                const uint64_t offset = static_cast<uint64_t>((1 + (rng_() % 10)) * 25);
                uint64_t px = (side == Side::Buy)
                    ? (fair > offset ? fair - offset : 100)
                    : (fair + offset);
                // Round to $0.25 tick grid for clean L2 aggregation
                px = std::max<uint64_t>(25, (px / 25) * 25);
                const uint32_t qty = 15 + static_cast<uint32_t>(rng_() % 140);
                const uint64_t id = exchange_.alloc_order_id();
                exchange_.submit_order({
                    id, 100 + (rng_() % 8), spec.symbol,
                    OrderType::Limit, TimeInForce::GTC, StpMode::None,
                    px, 0, qty, side
                });
                auto& idq = live_sim_ids_[spec.symbol];
                idq.push_back(id);
                if (idq.size() > 600) idq.pop_front();
            }

            // 2. Periodically submit crossing aggressive limit or market orders
            if (rng_() % 10 < 7) {
                const Side side = (rng_() % 2 == 0) ? Side::Buy : Side::Sell;
                const bool is_mkt = (rng_() % 4 == 0);
                const uint32_t qty = 10 + static_cast<uint32_t>(rng_() % 90);
                const uint64_t cross_px = (side == Side::Buy) ? (ba + 50) : (bb > 50 ? bb - 50 : 100);
                exchange_.submit_order({
                    exchange_.alloc_order_id(), 300 + (rng_() % 5), spec.symbol,
                    is_mkt ? OrderType::Market : OrderType::Limit,
                    is_mkt ? TimeInForce::IOC : TimeInForce::GTC,
                    StpMode::None,
                    is_mkt ? 0 : cross_px, 0, qty, side
                });
            }

            // 3. Replenish book depth if either side gets thin
            if (snap.bids.size() < 6) {
                for (int lvl = 1; lvl <= 6; ++lvl) {
                    const uint64_t px = ((fair > static_cast<uint64_t>(lvl * 25) ? fair - lvl * 25 : 100) / 25) * 25;
                    const uint64_t id = exchange_.alloc_order_id();
                    exchange_.submit_order({
                        id, 101, spec.symbol, OrderType::Limit, TimeInForce::GTC, StpMode::None,
                        px, 0, 50 + static_cast<uint32_t>(rng_() % 100), Side::Buy
                    });
                    live_sim_ids_[spec.symbol].push_back(id);
                }
            }
            if (snap.asks.size() < 6) {
                for (int lvl = 1; lvl <= 6; ++lvl) {
                    const uint64_t px = ((fair + static_cast<uint64_t>(lvl * 25)) / 25) * 25;
                    const uint64_t id = exchange_.alloc_order_id();
                    exchange_.submit_order({
                        id, 201, spec.symbol, OrderType::Limit, TimeInForce::GTC, StpMode::None,
                        px, 0, 50 + static_cast<uint32_t>(rng_() % 100), Side::Sell
                    });
                    live_sim_ids_[spec.symbol].push_back(id);
                }
            }

            // 4. Trim stale far-from-mid orders via real O(1) Cancel
            auto& idq = live_sim_ids_[spec.symbol];
            if (idq.size() > 160) {
                for (int c = 0; c < 3 && !idq.empty(); ++c) {
                    const uint64_t cid = idq.front();
                    idq.pop_front();
                    exchange_.submit_order({
                        cid, 0, spec.symbol, OrderType::Cancel,
                        TimeInForce::GTC, StpMode::None, 0, 0, 0, Side::Buy
                    });
                }
            }

            const uint64_t display_px = snap.last_price > 0 ? snap.last_price : mid;
            record_price(spec.symbol, display_px);
        }

        // Update rolling throughput
        const auto now = std::chrono::steady_clock::now();
        const double dt = std::chrono::duration<double>(now - last_tput_ts_).count();
        if (dt >= 0.8) {
            const auto agg = exchange_.get_aggregate_metrics();
            const uint64_t diff = (agg.total_processed >= last_total_processed_)
                ? (agg.total_processed - last_total_processed_)
                : 0;
            throughput_ops_.store(static_cast<uint64_t>(diff / dt), std::memory_order_relaxed);
            last_total_processed_ = agg.total_processed;
            last_tput_ts_ = now;
        }
    }

    void loop() {
        while (!stop_flag_.load(std::memory_order_acquire)) {
            if (running_.load(std::memory_order_relaxed)) {
                sim_step();
            }
            const int ms = std::max(40, tick_ms_.load(std::memory_order_relaxed));
            std::this_thread::sleep_for(std::chrono::milliseconds(ms));
        }
    }

public:
    MarketSimulator(CentralExchange& exchange, std::vector<TickerSpec> specs)
        : exchange_(exchange), specs_(std::move(specs)),
          last_tput_ts_(std::chrono::steady_clock::now()) {
        for (const auto& s : specs_) {
            exchange_.register_asset(s.symbol, s.base_price_ticks);
        }
        reset_and_seed();
        sim_thread_ = std::thread(&MarketSimulator::loop, this);
    }

    ~MarketSimulator() {
        stop_flag_.store(true, std::memory_order_release);
        if (sim_thread_.joinable()) sim_thread_.join();
    }

    void reset_and_seed() {
        std::lock_guard<std::mutex> lock(mtx_);
        exchange_.reset_all();
        for (const auto& s : specs_) {
            seed_ticker_locked(s);
        }
        exchange_.drain();
        last_total_processed_ = exchange_.get_aggregate_metrics().total_processed;
        last_tput_ts_ = std::chrono::steady_clock::now();
    }

    struct BurstResult {
        uint32_t orders_sent = 0;
        double   elapsed_ms  = 0.0;
        uint64_t ops_per_sec = 0;
    };

    BurstResult run_burst(const std::string& ticker, uint32_t count) {
        count = std::clamp<uint32_t>(count, 100, 100'000);
        uint64_t fair = 15000;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (auto it = fair_prices_.find(ticker); it != fair_prices_.end()) {
                fair = it->second;
            }
        }

        // Pre-build orders outside timed section
        std::vector<OrderRequest> batch;
        batch.reserve(count);
        for (uint32_t i = 0; i < count; ++i) {
            const Side side = (i % 2 == 0) ? Side::Buy : Side::Sell;
            const bool cross = (i % 5 == 0);
            const uint64_t off = static_cast<uint64_t>(((i % 8) + 1) * 25);
            const uint64_t px = cross
                ? (side == Side::Buy ? fair + 50 : (fair > 50 ? fair - 50 : 100))
                : (side == Side::Buy ? (fair > off ? fair - off : 100) : fair + off);
            batch.push_back({
                exchange_.alloc_order_id(), 500 + (i % 10), ticker,
                OrderType::Limit, TimeInForce::GTC, StpMode::None,
                px, 0, 10 + (i % 40), side
            });
        }

        const auto t0 = std::chrono::steady_clock::now();
        for (auto& req : batch) {
            exchange_.submit_order(std::move(req));
        }
        exchange_.drain();
        const auto t1 = std::chrono::steady_clock::now();

        const double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
        const uint64_t ops = ms > 0.0 ? static_cast<uint64_t>(count / (ms / 1000.0)) : 0;
        throughput_ops_.store(ops, std::memory_order_relaxed);
        return {count, ms, ops};
    }

    void set_running(bool on) noexcept { running_.store(on, std::memory_order_relaxed); }
    bool is_running() const noexcept { return running_.load(std::memory_order_relaxed); }
    void set_tick_ms(int ms) noexcept { tick_ms_.store(std::clamp(ms, 40, 2000), std::memory_order_relaxed); }
    int  tick_ms() const noexcept { return tick_ms_.load(std::memory_order_relaxed); }
    uint64_t throughput_ops() const noexcept { return throughput_ops_.load(std::memory_order_relaxed); }

    uint64_t open_price(const std::string& sym) const {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = open_prices_.find(sym);
        return it == open_prices_.end() ? 0 : it->second;
    }

    std::vector<double> get_history(const std::string& sym) const {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = price_history_.find(sym);
        if (it == price_history_.end()) return {};
        return {it->second.begin(), it->second.end()};
    }
};

} // namespace nexus
