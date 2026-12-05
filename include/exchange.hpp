#pragma once

#include "shard_worker.hpp"
#include "types.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace nexus {

// ============================================================================
// CENTRAL EXCHANGE GATEWAY
//   - Routes each ticker to a pinned ShardWorker (1:1 or consistent partition)
//   - Zero cross-ticker lock contention; strict FIFO per ticker
//   - Provides synchronous & asynchronous order APIs, snapshots, and telemetry
// ============================================================================
class CentralExchange {
private:
    std::vector<std::unique_ptr<ShardWorker>> workers_;
    std::unordered_map<std::string, size_t>   ticker_to_worker_;
    std::vector<std::string>                  tickers_;
    mutable std::mutex                        directory_mtx_;
    size_t                                    next_rr_worker_ = 0;
    std::atomic<uint64_t>                     next_order_id_{1};

    ShardWorker* resolve_worker(const std::string& ticker) const {
        std::lock_guard<std::mutex> lock(directory_mtx_);
        auto it = ticker_to_worker_.find(ticker);
        if (it == ticker_to_worker_.end()) return nullptr;
        return workers_[it->second].get();
    }

public:
    static constexpr size_t DEFAULT_POOL_PER_WORKER = 300'000;

    explicit CentralExchange(size_t worker_count = 4,
                             size_t pool_per_worker = DEFAULT_POOL_PER_WORKER) {
        worker_count = std::max<size_t>(1, worker_count);
        workers_.reserve(worker_count);
        for (size_t i = 0; i < worker_count; ++i) {
            workers_.push_back(std::make_unique<ShardWorker>(i, pool_per_worker));
        }
    }

    uint64_t alloc_order_id() noexcept {
        return next_order_id_.fetch_add(1, std::memory_order_relaxed);
    }

    void set_next_order_id(uint64_t v) noexcept {
        next_order_id_.store(v, std::memory_order_relaxed);
    }

    // Round-robin assignment guarantees even ticker spread across CPU cores
    size_t register_asset(const std::string& ticker, uint64_t initial_price_ticks = 0) {
        size_t wid = 0;
        {
            std::lock_guard<std::mutex> lock(directory_mtx_);
            if (auto it = ticker_to_worker_.find(ticker); it != ticker_to_worker_.end()) {
                return it->second;
            }
            wid = next_rr_worker_++ % workers_.size();
            ticker_to_worker_[ticker] = wid;
            tickers_.push_back(ticker);
        }
        workers_[wid]->register_ticker(ticker, initial_price_ticks);
        return wid;
    }

    std::vector<std::string> registered_tickers() const {
        std::lock_guard<std::mutex> lock(directory_mtx_);
        return tickers_;
    }

    size_t worker_count() const noexcept { return workers_.size(); }

    // Fire-and-forget async submission (benchmark & high-throughput path)
    bool submit_order(OrderRequest req) {
        ShardWorker* w = resolve_worker(req.ticker);
        if (!w) [[unlikely]] return false;
        w->enqueue_order(std::move(req));
        return true;
    }

    // Synchronous order submission (returns full fills / rejection details)
    OrderResult submit_order_sync(OrderRequest req) {
        ShardWorker* w = resolve_worker(req.ticker);
        if (!w) [[unlikely]] {
            OrderResult err;
            err.order_id = req.order_id;
            err.reject_reason = RejectReason::UnknownTicker;
            return err;
        }
        return w->submit_order_sync(std::move(req)).get();
    }

    void drain() {
        for (auto& w : workers_) w->drain();
    }

    L2Snapshot get_l2_snapshot(const std::string& ticker, size_t depth = 12) const {
        ShardWorker* w = resolve_worker(ticker);
        if (!w) return L2Snapshot{};
        return w->dispatch([ticker, depth](auto& shards, auto&) -> L2Snapshot {
            auto it = shards.find(ticker);
            if (it == shards.end()) return L2Snapshot{};
            return it->second->get_l2_snapshot(depth);
        }).get();
    }

    std::vector<OpenOrderView> get_open_orders(const std::string& ticker, size_t limit = 60) const {
        ShardWorker* w = resolve_worker(ticker);
        if (!w) return {};
        return w->dispatch([ticker, limit](auto& shards, auto&) -> std::vector<OpenOrderView> {
            auto it = shards.find(ticker);
            if (it == shards.end()) return {};
            return it->second->get_open_orders(limit);
        }).get();
    }

    std::vector<TradeReport> get_recent_trades(const std::string& ticker, size_t limit = 30) const {
        ShardWorker* w = resolve_worker(ticker);
        if (!w) return {};
        return w->dispatch([ticker, limit](auto& shards, auto&) -> std::vector<TradeReport> {
            auto it = shards.find(ticker);
            if (it == shards.end()) return {};
            return it->second->get_recent_trades(limit);
        }).get();
    }

    std::vector<TradeReport> get_all_recent_trades(size_t limit_per_ticker = 20) const {
        auto tickers = registered_tickers();
        std::vector<TradeReport> all;
        for (const auto& t : tickers) {
            auto trades = get_recent_trades(t, limit_per_ticker);
            all.insert(all.end(), trades.begin(), trades.end());
        }
        std::sort(all.begin(), all.end(), [](const TradeReport& a, const TradeReport& b) {
            return a.timestamp_ns > b.timestamp_ns;
        });
        if (all.size() > 50) all.resize(50);
        return all;
    }

    ShardMetrics get_metrics(const std::string& ticker) const {
        ShardWorker* w = resolve_worker(ticker);
        if (!w) return ShardMetrics{};
        return w->dispatch([ticker](auto& shards, auto&) -> ShardMetrics {
            auto it = shards.find(ticker);
            if (it == shards.end()) return ShardMetrics{};
            return it->second->get_metrics();
        }).get();
    }

    struct ExchangeAggregate {
        std::vector<ShardMetrics> shards;
        PoolStats                 pool;
        LatencyStats              latency;
        uint64_t                  total_processed = 0;
        uint64_t                  total_trades    = 0;
        uint64_t                  total_volume    = 0;
        uint64_t                  total_cancelled = 0;
        uint64_t                  total_modified  = 0;
        uint64_t                  total_rejected  = 0;
        size_t                    total_live      = 0;
        size_t                    total_stops     = 0;
    };

    ExchangeAggregate get_aggregate_metrics() const {
        ExchangeAggregate agg;
        LatencyHistogram merged_hist;

        std::vector<std::future<std::pair<PoolStats, std::vector<std::pair<ShardMetrics, LatencyHistogram>>>>> futs;
        futs.reserve(workers_.size());

        for (const auto& w : workers_) {
            futs.push_back(w->dispatch([](auto& shards, auto& pool) {
                PoolStats ps{pool.capacity(), pool.in_use(), pool.available(), pool.peak_use()};
                std::vector<std::pair<ShardMetrics, LatencyHistogram>> list;
                list.reserve(shards.size());
                for (auto& [sym, shard] : shards) {
                    list.emplace_back(shard->get_metrics(), shard->histogram());
                }
                return std::make_pair(ps, std::move(list));
            }));
        }

        for (auto& f : futs) {
            auto [ps, list] = f.get();
            agg.pool.capacity  += ps.capacity;
            agg.pool.in_use    += ps.in_use;
            agg.pool.available += ps.available;
            agg.pool.peak_use  += ps.peak_use;

            for (auto& [m, h] : list) {
                agg.total_processed += m.processed;
                agg.total_trades    += m.trades;
                agg.total_volume    += m.volume;
                agg.total_cancelled += m.cancelled;
                agg.total_modified  += m.modified;
                agg.total_rejected  += m.rejected;
                agg.total_live      += m.live_orders;
                agg.total_stops     += m.pending_stops;
                merged_hist.merge(h);
                agg.shards.push_back(std::move(m));
            }
        }

        std::sort(agg.shards.begin(), agg.shards.end(), [](const ShardMetrics& a, const ShardMetrics& b) {
            return a.ticker < b.ticker;
        });
        agg.latency = merged_hist.stats();
        return agg;
    }

    PoolStats get_pool_stats() const {
        PoolStats total;
        for (const auto& w : workers_) {
            PoolStats ps = w->dispatch([](auto&, auto& pool) {
                return PoolStats{pool.capacity(), pool.in_use(), pool.available(), pool.peak_use()};
            }).get();
            total.capacity  += ps.capacity;
            total.in_use    += ps.in_use;
            total.available += ps.available;
            total.peak_use  += ps.peak_use;
        }
        return total;
    }

    void reset_all() {
        for (const auto& w : workers_) {
            w->dispatch([](auto& shards, auto&) {
                for (auto& [sym, shard] : shards) {
                    shard->reset();
                }
            }).get();
        }
    }
};

} // namespace nexus
