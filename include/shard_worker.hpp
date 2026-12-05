#pragma once

#include "arena_pool.hpp"
#include "order_book_shard.hpp"
#include "types.hpp"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace nexus {

struct PoolStats {
    size_t capacity  = 0;
    size_t in_use    = 0;
    size_t available = 0;
    size_t peak_use  = 0;
};

// ============================================================================
// DEDICATED SHARD WORKER THREAD
//   - Owns its own ArenaPool<Order> (zero pool mutex contention)
//   - Owns a disjoint subset of tickers' OrderBookShards (zero shard mutexes)
//   - Uses double-buffered batch queue swapping to minimize queue lock overhead
//   - Guarantees strict FIFO order execution per ticker
// ============================================================================
class ShardWorker {
private:
    struct Task {
        enum class Kind : uint8_t { Order, Fn };
        Kind                  kind = Kind::Order;
        OrderRequest          req;
        std::function<void()> fn;
    };

    size_t worker_id_;
    ArenaPool<Order> pool_;
    std::unordered_map<std::string, std::unique_ptr<OrderBookShard>> shards_;

    std::vector<Task>       inbound_;
    std::mutex              queue_mtx_;
    std::condition_variable work_cv_;
    std::condition_variable drain_cv_;
    std::atomic<bool>       stop_flag_{false};
    std::atomic<size_t>     pending_tasks_{0};
    std::thread             thread_;

    void run_loop() {
        std::vector<Task> batch;
        batch.reserve(1024);

        while (true) {
            batch.clear();
            {
                std::unique_lock<std::mutex> lock(queue_mtx_);
                work_cv_.wait(lock, [this] {
                    return stop_flag_.load(std::memory_order_relaxed) || !inbound_.empty();
                });
                if (stop_flag_.load(std::memory_order_relaxed) && inbound_.empty()) {
                    return;
                }
                batch.swap(inbound_);
            }

            for (auto& task : batch) {
                if (task.kind == Task::Kind::Order) {
                    auto it = shards_.find(task.req.ticker);
                    if (it != shards_.end()) {
                        it->second->process_request(task.req);
                    }
                } else if (task.fn) {
                    task.fn();
                }
            }

            const size_t done = batch.size();
            if (pending_tasks_.fetch_sub(done, std::memory_order_acq_rel) == done) {
                std::lock_guard<std::mutex> lock(queue_mtx_);
                drain_cv_.notify_all();
            }
        }
    }

    void push_task(Task&& task) {
        pending_tasks_.fetch_add(1, std::memory_order_relaxed);
        {
            std::lock_guard<std::mutex> lock(queue_mtx_);
            inbound_.push_back(std::move(task));
        }
        work_cv_.notify_one();
    }

public:
    ShardWorker(size_t worker_id, size_t pool_capacity)
        : worker_id_(worker_id), pool_(pool_capacity) {
        inbound_.reserve(1024);
        thread_ = std::thread(&ShardWorker::run_loop, this);
    }

    ~ShardWorker() {
        stop_flag_.store(true, std::memory_order_release);
        work_cv_.notify_all();
        if (thread_.joinable()) thread_.join();
        // Destroy shards before pool_ destructs
        shards_.clear();
    }

    ShardWorker(const ShardWorker&) = delete;
    ShardWorker& operator=(const ShardWorker&) = delete;

    // Fire-and-forget hot path (used for high-throughput benchmarks & sim)
    void enqueue_order(OrderRequest req) {
        Task t;
        t.kind = Task::Kind::Order;
        t.req  = std::move(req);
        push_task(std::move(t));
    }

    // Synchronous order submission returning full OrderResult via future
    std::future<OrderResult> submit_order_sync(OrderRequest req) {
        auto promise = std::make_shared<std::promise<OrderResult>>();
        auto future  = promise->get_future();

        Task t;
        t.kind = Task::Kind::Fn;
        t.fn   = [this, r = std::move(req), promise]() mutable {
            auto it = shards_.find(r.ticker);
            if (it == shards_.end()) {
                OrderResult err;
                err.order_id = r.order_id;
                err.reject_reason = RejectReason::UnknownTicker;
                promise->set_value(std::move(err));
                return;
            }
            promise->set_value(it->second->process_request(r));
        };
        push_task(std::move(t));
        return future;
    }

    // Execute an arbitrary read/admin closure on the shard worker thread
    template <typename Fn>
    auto dispatch(Fn&& fn) -> std::future<decltype(fn(shards_, pool_))> {
        using R = decltype(fn(shards_, pool_));
        auto promise = std::make_shared<std::promise<R>>();
        auto future  = promise->get_future();

        Task t;
        t.kind = Task::Kind::Fn;
        t.fn   = [this, f = std::forward<Fn>(fn), promise]() mutable {
            if constexpr (std::is_void_v<R>) {
                f(shards_, pool_);
                promise->set_value();
            } else {
                promise->set_value(f(shards_, pool_));
            }
        };
        push_task(std::move(t));
        return future;
    }

    void register_ticker(const std::string& ticker, uint64_t initial_price_ticks = 0) {
        dispatch([this, ticker, initial_price_ticks](auto& shards, auto& pool) {
            auto [it, inserted] = shards.emplace(
                ticker, std::make_unique<OrderBookShard>(ticker, worker_id_, pool)
            );
            if (inserted && initial_price_ticks > 0) {
                it->second->set_last_price(initial_price_ticks);
            }
        }).get();
    }

    void drain() {
        std::unique_lock<std::mutex> lock(queue_mtx_);
        drain_cv_.wait(lock, [this] {
            return pending_tasks_.load(std::memory_order_acquire) == 0;
        });
    }

    size_t worker_id() const noexcept { return worker_id_; }
};

} // namespace nexus
