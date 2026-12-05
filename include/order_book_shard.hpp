#pragma once

#include "arena_pool.hpp"
#include "latency_histogram.hpp"
#include "types.hpp"

#include <algorithm>
#include <chrono>
#include <deque>
#include <functional>
#include <list>
#include <map>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace nexus {

// ============================================================================
// ISOLATED, LOCK-FREE (SINGLE-WRITER) ORDER BOOK SHARD
//
// Each ticker belongs to exactly one ShardWorker thread. Because only that
// single thread ever mutates this shard or its ArenaPool, zero mutexes are
// required on the matching hot path.
//
// Guarantees:
//   - Strict Price-Time Priority (FIFO within each price level)
//   - O(log P) price-level lookup, O(1) best-bid/ask, O(1) FIFO enqueue/pop
//   - O(1) cancel via stored std::list iterator
//   - Supports Limit (GTC/IOC/FOK/PostOnly), Market, Cancel, Modify,
//     StopMarket, StopLimit, and Self-Trade Prevention (STP).
// ============================================================================
class OrderBookShard {
public:
    using LevelList = std::list<Order*>;

    struct PriceLevel {
        uint64_t  total_qty = 0;
        LevelList orders;
    };

    using BidBook      = std::map<uint64_t, PriceLevel, std::greater<uint64_t>>;
    using AskBook      = std::map<uint64_t, PriceLevel, std::less<uint64_t>>;
    using StopBuyBook  = std::map<uint64_t, LevelList, std::less<uint64_t>>;
    using StopSellBook = std::map<uint64_t, LevelList, std::greater<uint64_t>>;

    struct OrderLoc {
        LevelList::iterator it;
        uint64_t            price   = 0;
        Side                side    = Side::Buy;
        bool                is_stop = false;
    };

    static constexpr size_t MAX_RECENT_TRADES = 512;

private:
    std::string       ticker_;
    size_t            worker_id_;
    ArenaPool<Order>& pool_;

    BidBook      bids_;
    AskBook      asks_;
    StopBuyBook  stop_buys_;
    StopSellBook stop_sells_;

    // O(1) order lookup for Cancel and Modify
    std::unordered_map<uint64_t, OrderLoc> live_orders_;

    // Telemetry
    uint64_t         orders_processed_ = 0;
    uint64_t         trades_executed_  = 0;
    uint64_t         total_volume_     = 0;
    uint64_t         orders_cancelled_ = 0;
    uint64_t         orders_modified_  = 0;
    uint64_t         orders_rejected_  = 0;
    uint64_t         stops_triggered_  = 0;
    uint64_t         stp_cancelled_    = 0;
    uint64_t         last_price_       = 0;
    uint64_t         next_trade_id_    = 1;
    LatencyHistogram latency_hist_;

    std::deque<TradeReport> recent_trades_;

    static uint64_t now_ns() noexcept {
        return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch()
            ).count()
        );
    }

    void record_trade(const TradeReport& tr) {
        if (recent_trades_.size() >= MAX_RECENT_TRADES) {
            recent_trades_.pop_back();
        }
        recent_trades_.push_front(tr);
    }

    // Check if an FOK order can be completely filled without mutating the book
    template <typename OppBook, typename CrossPred>
    bool can_fill_fok_impl(const OrderRequest& req,
                           const OppBook& opp_book,
                           CrossPred crosses) const noexcept {
        uint64_t needed = req.quantity;
        for (const auto& [px, level] : opp_book) {
            if (!crosses(px)) break;
            for (const Order* resting : level.orders) {
                if (req.trader_id != 0 && resting->trader_id == req.trader_id &&
                    req.stp != StpMode::None) {
                    if (req.stp == StpMode::CancelNewest || req.stp == StpMode::CancelBoth) {
                        return false;
                    }
                    // CancelOldest skips this resting order
                    continue;
                }
                if (resting->quantity >= needed) return true;
                needed -= resting->quantity;
            }
        }
        return false;
    }

    bool can_fill_fok(const OrderRequest& req) const noexcept {
        const bool is_mkt = (req.type == OrderType::Market);
        if (req.side == Side::Buy) {
            return can_fill_fok_impl(req, asks_, [is_mkt, limit = req.price](uint64_t ask_px) {
                return is_mkt || ask_px <= limit;
            });
        }
        return can_fill_fok_impl(req, bids_, [is_mkt, limit = req.price](uint64_t bid_px) {
            return is_mkt || bid_px >= limit;
        });
    }

    template <typename OppBook, typename CrossPred>
    uint32_t match_against(const OrderRequest& req,
                           OppBook& opp_book,
                           CrossPred crosses,
                           uint32_t remaining,
                           OrderResult& res) {
        bool stp_aborted = false;

        for (auto level_it = opp_book.begin();
             level_it != opp_book.end() && remaining > 0 && !stp_aborted; ) {
            const uint64_t level_px = level_it->first;
            if (!crosses(level_px)) break;

            PriceLevel& level = level_it->second;
            while (!level.orders.empty() && remaining > 0) {
                Order* resting = level.orders.front();

                // Self-Trade Prevention (STP)
                if (req.trader_id != 0 &&
                    resting->trader_id == req.trader_id &&
                    req.stp != StpMode::None) {
                    if (req.stp == StpMode::CancelNewest) {
                        ++stp_cancelled_;
                        if (res.filled_qty == 0) {
                            res.reject_reason = RejectReason::SelfTradeCancelled;
                        }
                        stp_aborted = true;
                        break;
                    } else if (req.stp == StpMode::CancelOldest) {
                        level.total_qty -= resting->quantity;
                        live_orders_.erase(resting->order_id);
                        pool_.deallocate(resting);
                        level.orders.pop_front();
                        ++stp_cancelled_;
                        ++orders_cancelled_;
                        continue;
                    } else if (req.stp == StpMode::CancelBoth) {
                        level.total_qty -= resting->quantity;
                        live_orders_.erase(resting->order_id);
                        pool_.deallocate(resting);
                        level.orders.pop_front();
                        stp_cancelled_ += 2;
                        ++orders_cancelled_;
                        remaining = 0;
                        stp_aborted = true;
                        break;
                    }
                }

                const uint32_t fill = std::min(remaining, resting->quantity);
                remaining          -= fill;
                resting->quantity  -= fill;
                level.total_qty    -= fill;

                last_price_   = level_px;
                total_volume_ += fill;
                ++trades_executed_;
                res.filled_qty += fill;

                TradeReport tr{
                    next_trade_id_++,
                    req.order_id,
                    resting->order_id,
                    level_px,
                    fill,
                    req.side,
                    now_ns(),
                    ticker_
                };
                record_trade(tr);
                res.fills.push_back(std::move(tr));

                if (resting->quantity == 0) {
                    live_orders_.erase(resting->order_id);
                    pool_.deallocate(resting);
                    level.orders.pop_front();
                }
            }

            if (level.orders.empty()) {
                level_it = opp_book.erase(level_it);
            } else if (!stp_aborted) {
                // Only reach here if remaining == 0
                break;
            } else {
                ++level_it;
            }
        }

        return stp_aborted ? 0 : remaining;
    }

    bool post_resting(const OrderRequest& req, uint32_t qty, OrderResult& res) {
        Order* slot = pool_.allocate();
        if (!slot) [[unlikely]] {
            ++orders_rejected_;
            res.accepted = false;
            res.reject_reason = RejectReason::PoolExhausted;
            return false;
        }
        slot->order_id      = req.order_id;
        slot->trader_id     = req.trader_id;
        slot->price         = req.price;
        slot->stop_price    = 0;
        slot->quantity      = qty;
        slot->orig_quantity = req.quantity;
        slot->side          = req.side;
        slot->type          = req.type;
        slot->tif           = req.tif;
        slot->stp           = req.stp;
        slot->is_stop       = 0;

        if (req.side == Side::Buy) {
            PriceLevel& lvl = bids_[req.price];
            lvl.orders.push_back(slot);
            lvl.total_qty += qty;
            live_orders_[req.order_id] = {std::prev(lvl.orders.end()), req.price, Side::Buy, false};
        } else {
            PriceLevel& lvl = asks_[req.price];
            lvl.orders.push_back(slot);
            lvl.total_qty += qty;
            live_orders_[req.order_id] = {std::prev(lvl.orders.end()), req.price, Side::Sell, false};
        }
        res.remaining_qty = qty;
        return true;
    }

    bool post_stop(const OrderRequest& req, OrderResult& res) {
        Order* slot = pool_.allocate();
        if (!slot) [[unlikely]] {
            ++orders_rejected_;
            res.accepted = false;
            res.reject_reason = RejectReason::PoolExhausted;
            return false;
        }
        slot->order_id      = req.order_id;
        slot->trader_id     = req.trader_id;
        slot->price         = req.price;
        slot->stop_price    = req.stop_price;
        slot->quantity      = req.quantity;
        slot->orig_quantity = req.quantity;
        slot->side          = req.side;
        slot->type          = req.type;
        slot->tif           = req.tif;
        slot->stp           = req.stp;
        slot->is_stop       = 1;

        if (req.side == Side::Buy) {
            LevelList& q = stop_buys_[req.stop_price];
            q.push_back(slot);
            live_orders_[req.order_id] = {std::prev(q.end()), req.stop_price, Side::Buy, true};
        } else {
            LevelList& q = stop_sells_[req.stop_price];
            q.push_back(slot);
            live_orders_[req.order_id] = {std::prev(q.end()), req.stop_price, Side::Sell, true};
        }
        res.accepted = true;
        res.remaining_qty = req.quantity;
        return true;
    }

    void erase_order_by_loc(uint64_t order_id, const OrderLoc& loc) {
        Order* target = *(loc.it);
        if (loc.is_stop) {
            if (loc.side == Side::Buy) {
                auto it = stop_buys_.find(loc.price);
                if (it != stop_buys_.end()) {
                    it->second.erase(loc.it);
                    if (it->second.empty()) stop_buys_.erase(it);
                }
            } else {
                auto it = stop_sells_.find(loc.price);
                if (it != stop_sells_.end()) {
                    it->second.erase(loc.it);
                    if (it->second.empty()) stop_sells_.erase(it);
                }
            }
        } else if (loc.side == Side::Buy) {
            auto it = bids_.find(loc.price);
            if (it != bids_.end()) {
                it->second.total_qty -= target->quantity;
                it->second.orders.erase(loc.it);
                if (it->second.orders.empty()) bids_.erase(it);
            }
        } else {
            auto it = asks_.find(loc.price);
            if (it != asks_.end()) {
                it->second.total_qty -= target->quantity;
                it->second.orders.erase(loc.it);
                if (it->second.orders.empty()) asks_.erase(it);
            }
        }
        pool_.deallocate(target);
        live_orders_.erase(order_id);
    }

    void collect_triggered_stops(std::vector<OrderRequest>& out) {
        if (last_price_ == 0) return;

        while (!stop_buys_.empty() && stop_buys_.begin()->first <= last_price_) {
            auto level_it = stop_buys_.begin();
            for (Order* o : level_it->second) {
                OrderRequest req;
                req.order_id  = o->order_id;
                req.trader_id = o->trader_id;
                req.ticker    = ticker_;
                req.type      = (o->type == OrderType::StopLimit) ? OrderType::Limit : OrderType::Market;
                req.tif       = (req.type == OrderType::Market) ? TimeInForce::IOC : o->tif;
                req.stp       = o->stp;
                req.price     = o->price;
                req.quantity  = o->quantity;
                req.side      = o->side;
                out.push_back(std::move(req));
                live_orders_.erase(o->order_id);
                pool_.deallocate(o);
                ++stops_triggered_;
            }
            stop_buys_.erase(level_it);
        }

        while (!stop_sells_.empty() && stop_sells_.begin()->first >= last_price_) {
            auto level_it = stop_sells_.begin();
            for (Order* o : level_it->second) {
                OrderRequest req;
                req.order_id  = o->order_id;
                req.trader_id = o->trader_id;
                req.ticker    = ticker_;
                req.type      = (o->type == OrderType::StopLimit) ? OrderType::Limit : OrderType::Market;
                req.tif       = (req.type == OrderType::Market) ? TimeInForce::IOC : o->tif;
                req.stp       = o->stp;
                req.price     = o->price;
                req.quantity  = o->quantity;
                req.side      = o->side;
                out.push_back(std::move(req));
                live_orders_.erase(o->order_id);
                pool_.deallocate(o);
                ++stops_triggered_;
            }
            stop_sells_.erase(level_it);
        }
    }

    void execute_aggressive_or_limit(const OrderRequest& req, OrderResult& res) {
        const bool is_mkt = (req.type == OrderType::Market);

        // PostOnly check: reject immediately if order would cross spread
        if (req.tif == TimeInForce::PostOnly) {
            if (is_mkt) {
                ++orders_rejected_;
                res.accepted = false;
                res.reject_reason = RejectReason::PostOnlyWouldCross;
                return;
            }
            const bool would_cross = (req.side == Side::Buy)
                ? (!asks_.empty() && asks_.begin()->first <= req.price)
                : (!bids_.empty() && bids_.begin()->first >= req.price);
            if (would_cross) {
                ++orders_rejected_;
                res.accepted = false;
                res.reject_reason = RejectReason::PostOnlyWouldCross;
                return;
            }
        }

        // FOK check: reject if insufficient crossable liquidity
        if (req.tif == TimeInForce::FOK && !can_fill_fok(req)) {
            ++orders_rejected_;
            res.accepted = false;
            res.reject_reason = RejectReason::FokInsufficientLiquidity;
            return;
        }

        res.accepted = true;
        uint32_t remaining = req.quantity;

        if (req.side == Side::Buy) {
            remaining = match_against(
                req, asks_,
                [is_mkt, limit = req.price](uint64_t ask_px) { return is_mkt || ask_px <= limit; },
                remaining, res
            );
        } else {
            remaining = match_against(
                req, bids_,
                [is_mkt, limit = req.price](uint64_t bid_px) { return is_mkt || bid_px >= limit; },
                remaining, res
            );
        }

        // Rest remainder only for Limit orders with GTC or PostOnly
        if (res.reject_reason == RejectReason::SelfTradeCancelled && res.filled_qty == 0) {
            res.accepted = false;
            return;
        }
        if (remaining > 0 && !is_mkt &&
            (req.tif == TimeInForce::GTC || req.tif == TimeInForce::PostOnly)) {
            post_resting(req, remaining, res);
        }
    }

public:
    OrderBookShard(std::string symbol, size_t worker_id, ArenaPool<Order>& pool)
        : ticker_(std::move(symbol)), worker_id_(worker_id), pool_(pool) {}

    ~OrderBookShard() {
        // Return any still-resting orders to the worker's pool before shard destruction
        for (auto& [id, loc] : live_orders_) {
            pool_.deallocate(*(loc.it));
        }
        live_orders_.clear();
    }

    OrderResult process_request(const OrderRequest& req) {
        const auto t0 = std::chrono::steady_clock::now();
        OrderResult res;
        res.order_id = req.order_id;

        switch (req.type) {
            case OrderType::Limit:
            case OrderType::Market: {
                if (req.quantity == 0) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::InvalidQuantity;
                    break;
                }
                if (req.type == OrderType::Limit && req.price == 0) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::InvalidPrice;
                    break;
                }
                if (live_orders_.contains(req.order_id)) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::DuplicateOrderId;
                    break;
                }
                execute_aggressive_or_limit(req, res);
                break;
            }

            case OrderType::StopMarket:
            case OrderType::StopLimit: {
                if (req.quantity == 0) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::InvalidQuantity;
                    break;
                }
                if (req.stop_price == 0) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::InvalidStopPrice;
                    break;
                }
                if (req.type == OrderType::StopLimit && req.price == 0) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::InvalidPrice;
                    break;
                }
                if (live_orders_.contains(req.order_id)) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::DuplicateOrderId;
                    break;
                }
                // Trigger immediately if last_price_ already breaches stop_price
                const bool already_triggered = (last_price_ > 0) &&
                    ((req.side == Side::Buy && last_price_ >= req.stop_price) ||
                     (req.side == Side::Sell && last_price_ <= req.stop_price));
                if (already_triggered) {
                    OrderRequest triggered = req;
                    triggered.type = (req.type == OrderType::StopLimit) ? OrderType::Limit : OrderType::Market;
                    if (triggered.type == OrderType::Market) triggered.tif = TimeInForce::IOC;
                    ++stops_triggered_;
                    execute_aggressive_or_limit(triggered, res);
                } else {
                    post_stop(req, res);
                }
                break;
            }

            case OrderType::Cancel: {
                auto it = live_orders_.find(req.order_id);
                if (it == live_orders_.end()) [[unlikely]] {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::OrderNotFound;
                    break;
                }
                erase_order_by_loc(req.order_id, it->second);
                ++orders_cancelled_;
                res.accepted = true;
                break;
            }

            case OrderType::Modify: {
                if (req.quantity == 0) {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::InvalidQuantity;
                    break;
                }
                auto it = live_orders_.find(req.order_id);
                if (it == live_orders_.end()) [[unlikely]] {
                    ++orders_rejected_;
                    res.reject_reason = RejectReason::OrderNotFound;
                    break;
                }
                OrderLoc loc = it->second;
                Order* ord = *(loc.it);

                if (loc.is_stop) {
                    OrderRequest updated;
                    updated.order_id   = ord->order_id;
                    updated.trader_id  = ord->trader_id;
                    updated.ticker     = ticker_;
                    updated.type       = ord->type;
                    updated.tif        = ord->tif;
                    updated.stp        = ord->stp;
                    updated.price      = (req.price > 0) ? req.price : ord->price;
                    updated.stop_price = (req.stop_price > 0) ? req.stop_price : ord->stop_price;
                    updated.quantity   = req.quantity;
                    updated.side       = ord->side;
                    erase_order_by_loc(req.order_id, loc);
                    post_stop(updated, res);
                    ++orders_modified_;
                    break;
                }

                const uint64_t new_price = (req.price > 0) ? req.price : ord->price;
                // In-place quantity reduction at identical price preserves FIFO priority!
                if (new_price == ord->price && req.quantity <= ord->quantity) {
                    const uint32_t delta = ord->quantity - req.quantity;
                    if (ord->side == Side::Buy) {
                        bids_[ord->price].total_qty -= delta;
                    } else {
                        asks_[ord->price].total_qty -= delta;
                    }
                    ord->quantity = req.quantity;
                    ++orders_modified_;
                    res.accepted = true;
                    res.remaining_qty = req.quantity;
                } else {
                    // Price changed or quantity increased: loses time priority, re-enters book
                    OrderRequest replacement;
                    replacement.order_id  = ord->order_id;
                    replacement.trader_id = ord->trader_id;
                    replacement.ticker    = ticker_;
                    replacement.type      = OrderType::Limit;
                    replacement.tif       = ord->tif;
                    replacement.stp       = ord->stp;
                    replacement.price     = new_price;
                    replacement.quantity  = req.quantity;
                    replacement.side      = ord->side;

                    erase_order_by_loc(req.order_id, loc);
                    execute_aggressive_or_limit(replacement, res);
                    if (res.accepted) ++orders_modified_;
                }
                break;
            }
        }

        // Iteratively trigger any stop orders crossed by trades above
        if (!res.fills.empty()) {
            std::vector<OrderRequest> pending_stops;
            collect_triggered_stops(pending_stops);
            for (size_t i = 0; i < pending_stops.size(); ++i) {
                OrderResult stop_res;
                stop_res.order_id = pending_stops[i].order_id;
                execute_aggressive_or_limit(pending_stops[i], stop_res);
                if (!stop_res.fills.empty()) {
                    res.fills.insert(res.fills.end(), stop_res.fills.begin(), stop_res.fills.end());
                    collect_triggered_stops(pending_stops);
                }
            }
        }

        const auto t1 = std::chrono::steady_clock::now();
        const uint64_t ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count()
        );
        res.latency_ns = ns;
        latency_hist_.record(ns);
        ++orders_processed_;
        return res;
    }

    L2Snapshot get_l2_snapshot(size_t depth = 12) const {
        L2Snapshot snap;
        snap.ticker       = ticker_;
        snap.best_bid     = bids_.empty() ? 0 : bids_.begin()->first;
        snap.best_ask     = asks_.empty() ? 0 : asks_.begin()->first;
        snap.last_price   = last_price_;
        snap.total_volume = total_volume_;

        for (const auto& [px, lvl] : bids_) {
            snap.total_bid_qty += lvl.total_qty;
            if (snap.bids.size() < depth) {
                snap.bids.push_back({px, lvl.total_qty, static_cast<uint32_t>(lvl.orders.size())});
            }
        }
        for (const auto& [px, lvl] : asks_) {
            snap.total_ask_qty += lvl.total_qty;
            if (snap.asks.size() < depth) {
                snap.asks.push_back({px, lvl.total_qty, static_cast<uint32_t>(lvl.orders.size())});
            }
        }
        return snap;
    }

    std::vector<OpenOrderView> get_open_orders(size_t limit = 50) const {
        std::vector<OpenOrderView> out;
        out.reserve(std::min(limit, live_orders_.size()));
        for (const auto& [id, loc] : live_orders_) {
            if (out.size() >= limit) break;
            const Order* o = *(loc.it);
            out.push_back({
                o->order_id,
                o->trader_id,
                ticker_,
                o->side,
                o->type,
                o->tif,
                o->price,
                o->stop_price,
                o->quantity,
                o->orig_quantity,
                o->is_stop != 0
            });
        }
        std::sort(out.begin(), out.end(), [](const OpenOrderView& a, const OpenOrderView& b) {
            return a.order_id > b.order_id;
        });
        return out;
    }

    std::vector<TradeReport> get_recent_trades(size_t limit = 30) const {
        const size_t n = std::min(limit, recent_trades_.size());
        return {recent_trades_.begin(), recent_trades_.begin() + static_cast<ptrdiff_t>(n)};
    }

    ShardMetrics get_metrics() const {
        size_t pending_stops = 0;
        for (const auto& [px, q] : stop_buys_) pending_stops += q.size();
        for (const auto& [px, q] : stop_sells_) pending_stops += q.size();

        return ShardMetrics{
            ticker_,
            worker_id_,
            orders_processed_,
            trades_executed_,
            total_volume_,
            orders_cancelled_,
            orders_modified_,
            orders_rejected_,
            stops_triggered_,
            stp_cancelled_,
            bids_.empty() ? 0 : bids_.begin()->first,
            asks_.empty() ? 0 : asks_.begin()->first,
            last_price_,
            live_orders_.size() - pending_stops,
            pending_stops,
            latency_hist_.stats()
        };
    }

    void set_last_price(uint64_t ticks) noexcept {
        if (last_price_ == 0) last_price_ = ticks;
    }

    const std::string& ticker() const noexcept { return ticker_; }
    size_t worker_id() const noexcept { return worker_id_; }
    const LatencyHistogram& histogram() const noexcept { return latency_hist_; }

    void reset() {
        for (auto& [id, loc] : live_orders_) {
            pool_.deallocate(*(loc.it));
        }
        live_orders_.clear();
        bids_.clear();
        asks_.clear();
        stop_buys_.clear();
        stop_sells_.clear();
        recent_trades_.clear();
        orders_processed_ = 0;
        trades_executed_  = 0;
        total_volume_     = 0;
        orders_cancelled_ = 0;
        orders_modified_  = 0;
        orders_rejected_  = 0;
        stops_triggered_  = 0;
        stp_cancelled_    = 0;
        latency_hist_.reset();
    }
};

} // namespace nexus
