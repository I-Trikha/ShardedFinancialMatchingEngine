#include "../include/arena_pool.hpp"
#include "../include/exchange.hpp"
#include "../include/latency_histogram.hpp"
#include "../include/order_book_shard.hpp"
#include "../include/types.hpp"

#include <cassert>
#include <iostream>
#include <string>
#include <vector>

using namespace nexus;

#define EXPECT_EQ(a, b)                                                                     \
    do {                                                                                    \
        if ((a) != (b)) {                                                                   \
            std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ << " " #a " != " #b        \
                      << " (" << (a) << " vs " << (b) << ")\n";                             \
            std::abort();                                                                   \
        }                                                                                   \
    } while (0)

#define EXPECT_TRUE(cond)                                                                   \
    do {                                                                                    \
        if (!(cond)) {                                                                      \
            std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ << " !(" #cond ")\n";       \
            std::abort();                                                                   \
        }                                                                                   \
    } while (0)

namespace {

void test_arena_pool() {
    ArenaPool<Order> pool(4);
    EXPECT_EQ(pool.capacity(), 4u);
    EXPECT_EQ(pool.available(), 4u);

    Order* p1 = pool.allocate();
    Order* p2 = pool.allocate();
    Order* p3 = pool.allocate();
    Order* p4 = pool.allocate();
    EXPECT_TRUE(p1 && p2 && p3 && p4);
    EXPECT_EQ(pool.available(), 0u);
    EXPECT_EQ(pool.allocate(), nullptr); // Exhausted

    pool.deallocate(p2);
    EXPECT_EQ(pool.available(), 1u);
    Order* p5 = pool.allocate();
    EXPECT_EQ(p5, p2); // Reuses freed slot in O(1)
    EXPECT_EQ(pool.peak_use(), 4u);
    std::cout << "[PASS] test_arena_pool\n";
}

void test_price_time_priority_and_partial_fills() {
    ArenaPool<Order> pool(64);
    OrderBookShard book("AAPL", 0, pool);

    // Two sells at $100.00: order 1 first, order 2 second; plus order 3 at $99.00 (better price)
    EXPECT_TRUE(book.process_request({1, 10, "AAPL", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(100.00), 0, 5, Side::Sell}).accepted);
    EXPECT_TRUE(book.process_request({2, 11, "AAPL", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(100.00), 0, 5, Side::Sell}).accepted);
    EXPECT_TRUE(book.process_request({3, 12, "AAPL", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(99.00), 0, 4, Side::Sell}).accepted);

    // Aggressive buy for 11 shares at $100.00 -> must fill #3 (4@99), then #1 (5@100), then 2 shares of #2 (2@100)
    auto res = book.process_request({4, 20, "AAPL", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(100.00), 0, 11, Side::Buy});
    EXPECT_TRUE(res.accepted);
    EXPECT_EQ(res.filled_qty, 11u);
    EXPECT_EQ(res.remaining_qty, 0u);
    EXPECT_EQ(res.fills.size(), 3u);

    EXPECT_EQ(res.fills[0].resting_id, 3u);
    EXPECT_EQ(res.fills[0].fill_price, to_ticks(99.00));
    EXPECT_EQ(res.fills[0].fill_quantity, 4u);

    EXPECT_EQ(res.fills[1].resting_id, 1u);
    EXPECT_EQ(res.fills[1].fill_price, to_ticks(100.00));
    EXPECT_EQ(res.fills[1].fill_quantity, 5u);

    EXPECT_EQ(res.fills[2].resting_id, 2u);
    EXPECT_EQ(res.fills[2].fill_price, to_ticks(100.00));
    EXPECT_EQ(res.fills[2].fill_quantity, 2u);

    auto snap = book.get_l2_snapshot();
    EXPECT_EQ(snap.best_ask, to_ticks(100.00));
    EXPECT_EQ(snap.total_ask_qty, 3u);
    std::cout << "[PASS] test_price_time_priority_and_partial_fills\n";
}

void test_cancel_and_modify_priority() {
    ArenaPool<Order> pool(64);
    OrderBookShard book("MSFT", 0, pool);

    book.process_request({10, 1, "MSFT", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(300.00), 0, 10, Side::Buy});
    book.process_request({11, 2, "MSFT", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(300.00), 0, 10, Side::Buy});
    book.process_request({12, 3, "MSFT", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(300.00), 0, 10, Side::Buy});

    // Reduce qty of #10 from 10 -> 4 at same price: MUST preserve time priority ahead of #11
    auto mod1 = book.process_request({10, 0, "MSFT", OrderType::Modify, TimeInForce::GTC, StpMode::None, to_ticks(300.00), 0, 4, Side::Buy});
    EXPECT_TRUE(mod1.accepted);

    // Increase qty of #11 from 10 -> 15: MUST lose time priority (moves behind #12)
    auto mod2 = book.process_request({11, 0, "MSFT", OrderType::Modify, TimeInForce::GTC, StpMode::None, to_ticks(300.00), 0, 15, Side::Buy});
    EXPECT_TRUE(mod2.accepted);

    // Cancel #12 in the middle
    auto cxl = book.process_request({12, 0, "MSFT", OrderType::Cancel, TimeInForce::GTC, StpMode::None, 0, 0, 0, Side::Buy});
    EXPECT_TRUE(cxl.accepted);

    // Sell 10 at market -> fills #10 (4), then #11 (6)
    auto sell = book.process_request({20, 9, "MSFT", OrderType::Market, TimeInForce::IOC, StpMode::None, 0, 0, 10, Side::Sell});
    EXPECT_EQ(sell.fills.size(), 2u);
    EXPECT_EQ(sell.fills[0].resting_id, 10u);
    EXPECT_EQ(sell.fills[0].fill_quantity, 4u);
    EXPECT_EQ(sell.fills[1].resting_id, 11u);
    EXPECT_EQ(sell.fills[1].fill_quantity, 6u);
    std::cout << "[PASS] test_cancel_and_modify_priority\n";
}

void test_tif_ioc_fok_postonly() {
    ArenaPool<Order> pool(64);
    OrderBookShard book("NVDA", 0, pool);

    book.process_request({1, 1, "NVDA", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(120.00), 0, 5, Side::Sell});
    book.process_request({2, 2, "NVDA", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(121.00), 0, 5, Side::Sell});

    // PostOnly crossing spread -> rejected, book untouched
    auto po = book.process_request({3, 3, "NVDA", OrderType::Limit, TimeInForce::PostOnly, StpMode::None, to_ticks(120.00), 0, 5, Side::Buy});
    EXPECT_TRUE(!po.accepted);
    EXPECT_TRUE(po.reject_reason == RejectReason::PostOnlyWouldCross);
    EXPECT_EQ(book.get_l2_snapshot().total_ask_qty, 10u);

    // FOK requiring 12 when only 10 available -> rejected atomically, book untouched
    auto fok_fail = book.process_request({4, 3, "NVDA", OrderType::Limit, TimeInForce::FOK, StpMode::None, to_ticks(125.00), 0, 12, Side::Buy});
    EXPECT_TRUE(!fok_fail.accepted);
    EXPECT_TRUE(fok_fail.reject_reason == RejectReason::FokInsufficientLiquidity);
    EXPECT_EQ(book.get_l2_snapshot().total_ask_qty, 10u);

    // IOC for 7 at $120.00 -> fills 5@120, cancels remaining 2 (never rests)
    auto ioc = book.process_request({5, 3, "NVDA", OrderType::Limit, TimeInForce::IOC, StpMode::None, to_ticks(120.00), 0, 7, Side::Buy});
    EXPECT_TRUE(ioc.accepted);
    EXPECT_EQ(ioc.filled_qty, 5u);
    EXPECT_EQ(ioc.remaining_qty, 0u);
    EXPECT_EQ(book.get_l2_snapshot().total_bid_qty, 0u);

    // FOK for exact remaining 5 at $121.00 -> succeeds
    auto fok_ok = book.process_request({6, 3, "NVDA", OrderType::Limit, TimeInForce::FOK, StpMode::None, to_ticks(121.00), 0, 5, Side::Buy});
    EXPECT_TRUE(fok_ok.accepted);
    EXPECT_EQ(fok_ok.filled_qty, 5u);
    EXPECT_EQ(book.get_l2_snapshot().total_ask_qty, 0u);
    std::cout << "[PASS] test_tif_ioc_fok_postonly\n";
}

void test_stop_orders_and_stp() {
    ArenaPool<Order> pool(64);
    OrderBookShard book("TSLA", 0, pool);

    // Resting asks: 5@700, 5@702
    book.process_request({1, 10, "TSLA", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(700.00), 0, 5, Side::Sell});
    book.process_request({2, 11, "TSLA", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(702.00), 0, 5, Side::Sell});

    // Arm StopLimit Buy: trigger=$700.00, limit=$702.00, qty=4
    auto stop = book.process_request({3, 20, "TSLA", OrderType::StopLimit, TimeInForce::GTC, StpMode::None, to_ticks(702.00), to_ticks(700.00), 4, Side::Buy});
    EXPECT_TRUE(stop.accepted);
    EXPECT_EQ(book.get_metrics().pending_stops, 1u);

    // Trade 2@700 -> sets last_price=$700.00, triggers StopLimit #3 which sweeps 3@700 + 1@702!
    auto trig = book.process_request({4, 30, "TSLA", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(700.00), 0, 2, Side::Buy});
    EXPECT_EQ(trig.fills.size(), 3u); // 2@700 (from #4) + 3@700 & 1@702 (from #3)
    EXPECT_EQ(book.get_metrics().pending_stops, 0u);
    EXPECT_EQ(book.get_metrics().stops_triggered, 1u);

    // STP CancelOldest: trader 11 already has 4 shares left on #2 @702.00; trader 11 buys @702 with CancelOldest
    auto stp_co = book.process_request({5, 11, "TSLA", OrderType::Limit, TimeInForce::GTC, StpMode::CancelOldest, to_ticks(702.00), 0, 3, Side::Buy});
    EXPECT_TRUE(stp_co.accepted);
    EXPECT_EQ(stp_co.filled_qty, 0u);
    EXPECT_EQ(stp_co.remaining_qty, 3u); // #2 cancelled, #5 rests on bid
    EXPECT_EQ(book.get_l2_snapshot().best_ask, 0u);
    EXPECT_EQ(book.get_l2_snapshot().best_bid, to_ticks(702.00));
    std::cout << "[PASS] test_stop_orders_and_stp\n";
}

void test_latency_histogram_and_sharded_fifo_determinism() {
    LatencyHistogram h;
    for (uint64_t i = 1; i <= 1000; ++i) h.record(i * 10);
    auto st = h.stats();
    EXPECT_EQ(st.count, 1000u);
    EXPECT_EQ(st.min_ns, 10u);
    EXPECT_EQ(st.max_ns, 10000u);
    EXPECT_TRUE(st.p50_ns >= 4000 && st.p50_ns <= 6000);
    EXPECT_TRUE(st.p99_ns >= 8000 && st.p99_ns <= 10000);

    // Multi-threaded determinism: 1,000 sequential resting bids on AAPL followed by 1,000 market sells
    // Because AAPL is pinned to one ShardWorker, fills MUST occur in exact FIFO order 1..1000!
    CentralExchange ex(4, 10'000);
    ex.register_asset("AAPL");
    ex.register_asset("TSLA");

    for (uint64_t id = 1; id <= 500; ++id) {
        ex.submit_order({id, 1, "AAPL", OrderType::Limit, TimeInForce::GTC, StpMode::None, to_ticks(150.00), 0, 1, Side::Buy});
    }
    ex.drain();

    for (uint64_t id = 501; id <= 1000; ++id) {
        ex.submit_order({id, 2, "AAPL", OrderType::Market, TimeInForce::IOC, StpMode::None, 0, 0, 1, Side::Sell});
    }
    ex.drain();

    auto trades = ex.get_recent_trades("AAPL", 500);
    EXPECT_EQ(trades.size(), 500u);
    // recent_trades is newest-first: trade[0] must be resting_id=500, trade[499] must be resting_id=1
    for (size_t i = 0; i < 500; ++i) {
        EXPECT_EQ(trades[i].resting_id, static_cast<uint64_t>(500 - i));
    }
    std::cout << "[PASS] test_latency_histogram_and_sharded_fifo_determinism\n";
}

} // namespace

int main() {
    std::cout << "Running NexusCore Engine Test Suite...\n";
    test_arena_pool();
    test_price_time_priority_and_partial_fills();
    test_cancel_and_modify_priority();
    test_tif_ioc_fok_postonly();
    test_stop_orders_and_stp();
    test_latency_histogram_and_sharded_fifo_determinism();
    std::cout << "All 6 test suites passed!\n";
    return 0;
}
