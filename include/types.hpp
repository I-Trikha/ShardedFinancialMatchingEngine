#pragma once

#include <cmath>
#include <cstdint>
#include <string>
#include <vector>

namespace nexus {

// Fixed-point price representation: 100 ticks = $1.00 (1 cent precision).
// Avoids IEEE-754 floating-point comparison issues in price-level maps.
inline constexpr uint64_t PRICE_SCALE = 100;

inline uint64_t to_ticks(double dollars) {
    if (dollars <= 0.0) return 0;
    return static_cast<uint64_t>(std::llround(dollars * static_cast<double>(PRICE_SCALE)));
}

inline double from_ticks(uint64_t ticks) {
    return static_cast<double>(ticks) / static_cast<double>(PRICE_SCALE);
}

enum class Side : uint8_t {
    Buy  = 0,
    Sell = 1
};

enum class OrderType : uint8_t {
    Limit      = 0,
    Market     = 1,
    Cancel     = 2,
    Modify     = 3,
    StopMarket = 4,
    StopLimit  = 5
};

enum class TimeInForce : uint8_t {
    GTC      = 0, // Good-Til-Cancelled: rests unfilled remainder
    IOC      = 1, // Immediate-or-Cancel: fills immediately, cancels remainder
    FOK      = 2, // Fill-or-Kill: all-or-nothing immediate execution
    PostOnly = 3  // Maker-only: rejects if order would cross spread
};

enum class StpMode : uint8_t {
    None         = 0,
    CancelNewest = 1, // Rejects/cancels the incoming aggressor order
    CancelOldest = 2, // Cancels the resting order and continues matching
    CancelBoth   = 3  // Cancels both orders and stops matching that unit
};

enum class RejectReason : uint8_t {
    None = 0,
    UnknownTicker,
    InvalidQuantity,
    InvalidPrice,
    InvalidStopPrice,
    DuplicateOrderId,
    OrderNotFound,
    PoolExhausted,
    FokInsufficientLiquidity,
    PostOnlyWouldCross,
    SelfTradeCancelled
};

inline const char* to_string(Side s) {
    return s == Side::Buy ? "Buy" : "Sell";
}

inline const char* to_string(OrderType t) {
    switch (t) {
        case OrderType::Limit:      return "Limit";
        case OrderType::Market:     return "Market";
        case OrderType::Cancel:     return "Cancel";
        case OrderType::Modify:     return "Modify";
        case OrderType::StopMarket: return "StopMarket";
        case OrderType::StopLimit:  return "StopLimit";
    }
    return "Unknown";
}

inline const char* to_string(TimeInForce tif) {
    switch (tif) {
        case TimeInForce::GTC:      return "GTC";
        case TimeInForce::IOC:      return "IOC";
        case TimeInForce::FOK:      return "FOK";
        case TimeInForce::PostOnly: return "PostOnly";
    }
    return "GTC";
}

inline const char* to_string(RejectReason r) {
    switch (r) {
        case RejectReason::None:                     return "None";
        case RejectReason::UnknownTicker:            return "UnknownTicker";
        case RejectReason::InvalidQuantity:          return "InvalidQuantity";
        case RejectReason::InvalidPrice:             return "InvalidPrice";
        case RejectReason::InvalidStopPrice:         return "InvalidStopPrice";
        case RejectReason::DuplicateOrderId:         return "DuplicateOrderId";
        case RejectReason::OrderNotFound:            return "OrderNotFound";
        case RejectReason::PoolExhausted:            return "PoolExhausted";
        case RejectReason::FokInsufficientLiquidity: return "FokInsufficientLiquidity";
        case RejectReason::PostOnlyWouldCross:       return "PostOnlyWouldCross";
        case RejectReason::SelfTradeCancelled:       return "SelfTradeCancelled";
    }
    return "Unknown";
}

// Compact 48-byte cache-friendly resting order slot stored in ArenaPool.
struct Order {
    uint64_t    order_id;
    uint64_t    trader_id;
    uint64_t    price;
    uint64_t    stop_price;
    uint32_t    quantity;
    uint32_t    orig_quantity;
    Side        side;
    OrderType   type;
    TimeInForce tif;
    StpMode     stp;
    uint8_t     is_stop;
    uint8_t     _pad[3];
};
static_assert(sizeof(Order) == 48, "Order struct must be exactly 48 bytes");

struct OrderRequest {
    uint64_t    order_id   = 0;
    uint64_t    trader_id  = 0;
    std::string ticker;
    OrderType   type       = OrderType::Limit;
    TimeInForce tif        = TimeInForce::GTC;
    StpMode     stp        = StpMode::None;
    uint64_t    price      = 0; // In ticks (cents)
    uint64_t    stop_price = 0; // Trigger price in ticks for Stop orders
    uint32_t    quantity   = 0;
    Side        side       = Side::Buy;
};

struct TradeReport {
    uint64_t    trade_id      = 0;
    uint64_t    aggressive_id = 0;
    uint64_t    resting_id    = 0;
    uint64_t    fill_price    = 0; // In ticks
    uint32_t    fill_quantity = 0;
    Side        aggressor_side = Side::Buy;
    uint64_t    timestamp_ns  = 0;
    std::string ticker;
};

struct OrderResult {
    uint64_t                 order_id      = 0;
    bool                     accepted      = false;
    RejectReason             reject_reason = RejectReason::None;
    uint32_t                 filled_qty    = 0;
    uint32_t                 remaining_qty = 0;
    uint64_t                 latency_ns    = 0;
    std::vector<TradeReport> fills;
};

struct PriceLevelView {
    uint64_t price       = 0;
    uint64_t total_qty   = 0;
    uint32_t order_count = 0;
};

struct OpenOrderView {
    uint64_t    order_id      = 0;
    uint64_t    trader_id     = 0;
    std::string ticker;
    Side        side          = Side::Buy;
    OrderType   type          = OrderType::Limit;
    TimeInForce tif           = TimeInForce::GTC;
    uint64_t    price         = 0;
    uint64_t    stop_price    = 0;
    uint32_t    quantity      = 0;
    uint32_t    orig_quantity = 0;
    bool        is_stop       = false;
};

struct L2Snapshot {
    std::string                 ticker;
    uint64_t                    best_bid     = 0;
    uint64_t                    best_ask     = 0;
    uint64_t                    last_price   = 0;
    uint64_t                    total_volume = 0;
    uint64_t                    total_bid_qty = 0;
    uint64_t                    total_ask_qty = 0;
    std::vector<PriceLevelView> bids; // Descending by price
    std::vector<PriceLevelView> asks; // Ascending by price
};

struct LatencyStats {
    uint64_t count  = 0;
    uint64_t min_ns = 0;
    uint64_t avg_ns = 0;
    uint64_t p50_ns = 0;
    uint64_t p95_ns = 0;
    uint64_t p99_ns = 0;
    uint64_t p999_ns = 0;
    uint64_t max_ns = 0;
};

struct ShardMetrics {
    std::string  ticker;
    size_t       worker_id      = 0;
    uint64_t     processed      = 0;
    uint64_t     trades         = 0;
    uint64_t     volume         = 0;
    uint64_t     cancelled      = 0;
    uint64_t     modified       = 0;
    uint64_t     rejected       = 0;
    uint64_t     stops_triggered = 0;
    uint64_t     stp_cancelled  = 0;
    uint64_t     best_bid       = 0;
    uint64_t     best_ask       = 0;
    uint64_t     last_price     = 0;
    size_t       live_orders    = 0;
    size_t       pending_stops  = 0;
    LatencyStats latency;
};

} // namespace nexus
