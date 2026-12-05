#pragma once

#include "exchange.hpp"
#include "market_simulator.hpp"
#include "types.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <csignal>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace nexus {

namespace json_util {

inline std::string escape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 4);
    for (char c : s) {
        if (c == '"') out += "\\\"";
        else if (c == '\\') out += "\\\\";
        else if (c == '\n') out += "\\n";
        else if (c == '\r') out += "\\r";
        else out += c;
    }
    return out;
}

inline std::optional<std::string> find_raw_value(const std::string& body, const std::string& key) {
    const std::string pat = "\"" + key + "\"";
    size_t pos = body.find(pat);
    if (pos == std::string::npos) return std::nullopt;
    pos = body.find(':', pos + pat.size());
    if (pos == std::string::npos) return std::nullopt;
    ++pos;
    while (pos < body.size() && std::isspace(static_cast<unsigned char>(body[pos]))) ++pos;
    if (pos >= body.size()) return std::nullopt;

    if (body[pos] == '"') {
        size_t end = pos + 1;
        while (end < body.size()) {
            if (body[end] == '\\') { end += 2; continue; }
            if (body[end] == '"') break;
            ++end;
        }
        return body.substr(pos + 1, end - pos - 1);
    }

    size_t end = pos;
    while (end < body.size() && body[end] != ',' && body[end] != '}' &&
           !std::isspace(static_cast<unsigned char>(body[end]))) {
        ++end;
    }
    return body.substr(pos, end - pos);
}

inline std::string get_str(const std::string& body, const std::string& key, const std::string& def = "") {
    auto v = find_raw_value(body, key);
    return v ? *v : def;
}

inline double get_double(const std::string& body, const std::string& key, double def = 0.0) {
    auto v = find_raw_value(body, key);
    if (!v || v->empty() || *v == "null") return def;
    try { return std::stod(*v); } catch (...) { return def; }
}

inline uint64_t get_u64(const std::string& body, const std::string& key, uint64_t def = 0) {
    auto v = find_raw_value(body, key);
    if (!v || v->empty() || *v == "null") return def;
    try { return std::stoull(*v); } catch (...) { return def; }
}

inline bool get_bool(const std::string& body, const std::string& key, bool def = false) {
    auto v = find_raw_value(body, key);
    if (!v) return def;
    if (*v == "true" || *v == "1") return true;
    if (*v == "false" || *v == "0") return false;
    return def;
}

} // namespace json_util

// ============================================================================
// ZERO-DEPENDENCY EMBEDDED POSIX HTTP/1.1 + JSON SERVER
// ============================================================================
class HttpServer {
private:
    CentralExchange& exchange_;
    MarketSimulator& sim_;
    uint16_t         port_;
    std::string      html_path_;

    static Side parse_side(const std::string& s) {
        return (s == "Sell" || s == "SELL" || s == "sell") ? Side::Sell : Side::Buy;
    }

    static OrderType parse_type(const std::string& s) {
        if (s == "Market")     return OrderType::Market;
        if (s == "Cancel")     return OrderType::Cancel;
        if (s == "Modify")     return OrderType::Modify;
        if (s == "StopMarket") return OrderType::StopMarket;
        if (s == "StopLimit")  return OrderType::StopLimit;
        return OrderType::Limit;
    }

    static TimeInForce parse_tif(const std::string& s) {
        if (s == "IOC")      return TimeInForce::IOC;
        if (s == "FOK")      return TimeInForce::FOK;
        if (s == "PostOnly") return TimeInForce::PostOnly;
        return TimeInForce::GTC;
    }

    static StpMode parse_stp(const std::string& s) {
        if (s == "CancelNewest") return StpMode::CancelNewest;
        if (s == "CancelOldest") return StpMode::CancelOldest;
        if (s == "CancelBoth")   return StpMode::CancelBoth;
        return StpMode::None;
    }

    std::string load_html() const {
        std::ifstream f(html_path_, std::ios::binary);
        if (!f) return "";
        std::ostringstream ss;
        ss << f.rdbuf();
        return ss.str();
    }

    static std::string extract_query_param(const std::string& target, const std::string& key) {
        const size_t q = target.find('?');
        if (q == std::string::npos) return "";
        const std::string query = target.substr(q + 1);
        const std::string pat = key + "=";
        size_t pos = query.find(pat);
        if (pos == std::string::npos) return "";
        pos += pat.size();
        size_t end = query.find('&', pos);
        return query.substr(pos, end == std::string::npos ? std::string::npos : end - pos);
    }

    std::string build_state_json(const std::string& active_ticker) const {
        const auto agg = exchange_.get_aggregate_metrics();
        const std::string sym = active_ticker.empty()
            ? (agg.shards.empty() ? "AAPL" : agg.shards[0].ticker)
            : active_ticker;
        const auto snap = exchange_.get_l2_snapshot(sym, 12);
        const auto open_orders = exchange_.get_open_orders(sym, 40);
        const auto trades = exchange_.get_all_recent_trades(15);

        std::ostringstream o;
        o << std::fixed << std::setprecision(2);
        o << "{";
        o << "\"engine\":\"C++20 Sharded Engine\",";
        o << "\"workers\":" << exchange_.worker_count() << ",";
        o << "\"active_ticker\":\"" << json_util::escape(sym) << "\",";
        o << "\"sim\":{"
          << "\"running\":" << (sim_.is_running() ? "true" : "false") << ","
          << "\"tick_ms\":" << sim_.tick_ms() << ","
          << "\"throughput_ops\":" << sim_.throughput_ops()
          << "},";

        o << "\"aggregate\":{"
          << "\"processed\":" << agg.total_processed << ","
          << "\"trades\":" << agg.total_trades << ","
          << "\"volume\":" << agg.total_volume << ","
          << "\"cancelled\":" << agg.total_cancelled << ","
          << "\"modified\":" << agg.total_modified << ","
          << "\"rejected\":" << agg.total_rejected << ","
          << "\"live_orders\":" << agg.total_live << ","
          << "\"pending_stops\":" << agg.total_stops << ","
          << "\"pool\":{"
          << "\"capacity\":" << agg.pool.capacity << ","
          << "\"in_use\":" << agg.pool.in_use << ","
          << "\"available\":" << agg.pool.available << ","
          << "\"peak_use\":" << agg.pool.peak_use
          << "},"
          << "\"latency\":{"
          << "\"min_ns\":" << agg.latency.min_ns << ","
          << "\"avg_ns\":" << agg.latency.avg_ns << ","
          << "\"p50_ns\":" << agg.latency.p50_ns << ","
          << "\"p95_ns\":" << agg.latency.p95_ns << ","
          << "\"p99_ns\":" << agg.latency.p99_ns << ","
          << "\"p999_ns\":" << agg.latency.p999_ns << ","
          << "\"max_ns\":" << agg.latency.max_ns
          << "}"
          << "},";

        // Tickers array
        o << "\"tickers\":[";
        for (size_t i = 0; i < agg.shards.size(); ++i) {
            const auto& m = agg.shards[i];
            const double open_px = from_ticks(sim_.open_price(m.ticker));
            const double last_px = from_ticks(m.last_price > 0 ? m.last_price : (m.best_bid + m.best_ask) / 2);
            const double pct = (open_px > 0.0) ? ((last_px - open_px) / open_px * 100.0) : 0.0;
            const auto hist = sim_.get_history(m.ticker);

            if (i > 0) o << ",";
            o << "{"
              << "\"ticker\":\"" << json_util::escape(m.ticker) << "\","
              << "\"worker_id\":" << m.worker_id << ","
              << "\"last_price\":" << last_px << ","
              << "\"open_price\":" << open_px << ","
              << "\"change_pct\":" << pct << ","
              << "\"best_bid\":" << from_ticks(m.best_bid) << ","
              << "\"best_ask\":" << from_ticks(m.best_ask) << ","
              << "\"volume\":" << m.volume << ","
              << "\"processed\":" << m.processed << ","
              << "\"trades\":" << m.trades << ","
              << "\"live_orders\":" << m.live_orders << ","
              << "\"pending_stops\":" << m.pending_stops << ","
              << "\"avg_ns\":" << m.latency.avg_ns << ","
              << "\"p99_ns\":" << m.latency.p99_ns << ","
              << "\"history\":[";
            for (size_t h = 0; h < hist.size(); ++h) {
                if (h > 0) o << ",";
                o << hist[h];
            }
            o << "]}";
        }
        o << "],";

        // Active order book snapshot
        o << "\"book\":{"
          << "\"ticker\":\"" << json_util::escape(snap.ticker) << "\","
          << "\"best_bid\":" << from_ticks(snap.best_bid) << ","
          << "\"best_ask\":" << from_ticks(snap.best_ask) << ","
          << "\"last_price\":" << from_ticks(snap.last_price) << ","
          << "\"total_volume\":" << snap.total_volume << ","
          << "\"total_bid_qty\":" << snap.total_bid_qty << ","
          << "\"total_ask_qty\":" << snap.total_ask_qty << ","
          << "\"bids\":[";
        for (size_t i = 0; i < snap.bids.size(); ++i) {
            if (i > 0) o << ",";
            o << "{\"price\":" << from_ticks(snap.bids[i].price)
              << ",\"qty\":" << snap.bids[i].total_qty
              << ",\"count\":" << snap.bids[i].order_count << "}";
        }
        o << "],\"asks\":[";
        for (size_t i = 0; i < snap.asks.size(); ++i) {
            if (i > 0) o << ",";
            o << "{\"price\":" << from_ticks(snap.asks[i].price)
              << ",\"qty\":" << snap.asks[i].total_qty
              << ",\"count\":" << snap.asks[i].order_count << "}";
        }
        o << "]},";

        // Recent trades
        o << "\"trades\":[";
        for (size_t i = 0; i < trades.size(); ++i) {
            const auto& tr = trades[i];
            if (i > 0) o << ",";
            o << "{\"id\":" << tr.trade_id
              << ",\"ticker\":\"" << json_util::escape(tr.ticker) << "\""
              << ",\"side\":\"" << to_string(tr.aggressor_side) << "\""
              << ",\"price\":" << from_ticks(tr.fill_price)
              << ",\"qty\":" << tr.fill_quantity
              << ",\"aggr_id\":" << tr.aggressive_id
              << ",\"rest_id\":" << tr.resting_id << "}";
        }
        o << "],";

        // Open resting / pending stop orders
        o << "\"open_orders\":[";
        for (size_t i = 0; i < open_orders.size(); ++i) {
            const auto& ord = open_orders[i];
            if (i > 0) o << ",";
            o << "{\"order_id\":" << ord.order_id
              << ",\"trader_id\":" << ord.trader_id
              << ",\"ticker\":\"" << json_util::escape(ord.ticker) << "\""
              << ",\"side\":\"" << to_string(ord.side) << "\""
              << ",\"type\":\"" << to_string(ord.type) << "\""
              << ",\"tif\":\"" << to_string(ord.tif) << "\""
              << ",\"price\":" << from_ticks(ord.price)
              << ",\"stop_price\":" << from_ticks(ord.stop_price)
              << ",\"qty\":" << ord.quantity
              << ",\"orig_qty\":" << ord.orig_quantity
              << ",\"is_stop\":" << (ord.is_stop ? "true" : "false") << "}";
        }
        o << "]}";
        return o.str();
    }

    std::string handle_order_post(const std::string& body) {
        OrderRequest req;
        req.ticker     = json_util::get_str(body, "ticker", "AAPL");
        req.side       = parse_side(json_util::get_str(body, "side", "Buy"));
        req.type       = parse_type(json_util::get_str(body, "type", "Limit"));
        req.tif        = parse_tif(json_util::get_str(body, "tif", "GTC"));
        req.stp        = parse_stp(json_util::get_str(body, "stp", "None"));
        req.price      = to_ticks(json_util::get_double(body, "price", 0.0));
        req.stop_price = to_ticks(json_util::get_double(body, "stop_price", 0.0));
        req.quantity   = static_cast<uint32_t>(json_util::get_u64(body, "quantity", 0));
        req.trader_id  = json_util::get_u64(body, "trader_id", 0);

        uint64_t oid = json_util::get_u64(body, "order_id", 0);
        if (oid == 0 && req.type != OrderType::Cancel && req.type != OrderType::Modify) {
            oid = exchange_.alloc_order_id();
        }
        req.order_id = oid;

        const OrderResult res = exchange_.submit_order_sync(std::move(req));

        std::ostringstream o;
        o << std::fixed << std::setprecision(2);
        o << "{"
          << "\"accepted\":" << (res.accepted ? "true" : "false") << ","
          << "\"order_id\":" << res.order_id << ","
          << "\"reject_reason\":\"" << to_string(res.reject_reason) << "\","
          << "\"filled_qty\":" << res.filled_qty << ","
          << "\"remaining_qty\":" << res.remaining_qty << ","
          << "\"latency_ns\":" << res.latency_ns << ","
          << "\"fills\":[";
        for (size_t i = 0; i < res.fills.size(); ++i) {
            if (i > 0) o << ",";
            o << "{\"price\":" << from_ticks(res.fills[i].fill_price)
              << ",\"qty\":" << res.fills[i].fill_quantity << "}";
        }
        o << "]}";
        return o.str();
    }

    static void send_http(int fd, int status, const char* status_text,
                          const char* content_type, const std::string& body) {
        std::ostringstream hdr;
        hdr << "HTTP/1.1 " << status << " " << status_text << "\r\n"
            << "Content-Type: " << content_type << "\r\n"
            << "Content-Length: " << body.size() << "\r\n"
            << "Access-Control-Allow-Origin: *\r\n"
            << "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n"
            << "Access-Control-Allow-Headers: Content-Type\r\n"
            << "Cache-Control: no-store\r\n"
            << "Connection: close\r\n\r\n";
        const std::string header_str = hdr.str();
        send_all(fd, header_str.data(), header_str.size());
        if (!body.empty()) send_all(fd, body.data(), body.size());
    }

    static void send_all(int fd, const char* data, size_t len) {
        size_t sent = 0;
        while (sent < len) {
            const ssize_t n = ::send(fd, data + sent, len - sent, 0);
            if (n <= 0) break;
            sent += static_cast<size_t>(n);
        }
    }

    void handle_client(int client_fd) {
        std::string raw;
        raw.reserve(4096);
        char buf[4096];
        size_t hdr_end = std::string::npos;

        while ((hdr_end = raw.find("\r\n\r\n")) == std::string::npos) {
            const ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
            if (n <= 0) { ::close(client_fd); return; }
            raw.append(buf, static_cast<size_t>(n));
            if (raw.size() > 65536) { ::close(client_fd); return; }
        }

        const std::string headers = raw.substr(0, hdr_end);
        size_t content_len = 0;
        {
            std::string lower = headers;
            std::transform(lower.begin(), lower.end(), lower.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            const size_t cl_pos = lower.find("content-length:");
            if (cl_pos != std::string::npos) {
                size_t val_start = cl_pos + 15;
                while (val_start < lower.size() && lower[val_start] == ' ') ++val_start;
                try { content_len = static_cast<size_t>(std::stoul(lower.substr(val_start))); }
                catch (...) { content_len = 0; }
            }
        }

        std::string body = raw.substr(hdr_end + 4);
        while (body.size() < content_len && body.size() < 262144) {
            const ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
            if (n <= 0) break;
            body.append(buf, static_cast<size_t>(n));
        }
        if (body.size() > content_len) body.resize(content_len);

        std::istringstream line_ss(headers);
        std::string method, target;
        line_ss >> method >> target;

        const size_t qpos = target.find('?');
        const std::string path = (qpos == std::string::npos) ? target : target.substr(0, qpos);

        if (method == "OPTIONS") {
            send_http(client_fd, 204, "No Content", "text/plain", "");
        } else if (method == "GET" && (path == "/" || path == "/index.html")) {
            const std::string html = load_html();
            if (html.empty()) {
                send_http(client_fd, 404, "Not Found", "text/plain", "index.html not found");
            } else {
                send_http(client_fd, 200, "OK", "text/html; charset=utf-8", html);
            }
        } else if (method == "GET" && path == "/api/state") {
            const std::string ticker = extract_query_param(target, "ticker");
            send_http(client_fd, 200, "OK", "application/json", build_state_json(ticker));
        } else if (method == "POST" && path == "/api/order") {
            send_http(client_fd, 200, "OK", "application/json", handle_order_post(body));
        } else if (method == "POST" && path == "/api/sim") {
            if (json_util::find_raw_value(body, "running")) {
                sim_.set_running(json_util::get_bool(body, "running", true));
            }
            if (json_util::find_raw_value(body, "tick_ms")) {
                sim_.set_tick_ms(static_cast<int>(json_util::get_u64(body, "tick_ms", 250)));
            }
            std::ostringstream o;
            o << "{\"running\":" << (sim_.is_running() ? "true" : "false")
              << ",\"tick_ms\":" << sim_.tick_ms() << "}";
            send_http(client_fd, 200, "OK", "application/json", o.str());
        } else if (method == "POST" && path == "/api/burst") {
            const std::string ticker = json_util::get_str(body, "ticker", "AAPL");
            const uint32_t count = static_cast<uint32_t>(json_util::get_u64(body, "count", 5000));
            const auto br = sim_.run_burst(ticker, count);
            std::ostringstream o;
            o << std::fixed << std::setprecision(2)
              << "{\"orders_sent\":" << br.orders_sent
              << ",\"elapsed_ms\":" << br.elapsed_ms
              << ",\"ops_per_sec\":" << br.ops_per_sec << "}";
            send_http(client_fd, 200, "OK", "application/json", o.str());
        } else if (method == "POST" && path == "/api/reset") {
            sim_.reset_and_seed();
            send_http(client_fd, 200, "OK", "application/json", "{\"ok\":true}");
        } else {
            send_http(client_fd, 404, "Not Found", "application/json", "{\"error\":\"not_found\"}");
        }

        ::close(client_fd);
    }

public:
    HttpServer(CentralExchange& exchange, MarketSimulator& sim,
               uint16_t port = 8080, std::string html_path = "index.html")
        : exchange_(exchange), sim_(sim), port_(port), html_path_(std::move(html_path)) {}

    bool run(std::atomic<bool>& stop_signal) {
        std::signal(SIGPIPE, SIG_IGN);

        const int server_fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (server_fd < 0) {
            std::cerr << "[-] Failed to create socket\n";
            return false;
        }

        int opt = 1;
        ::setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        // Allow accept loop to check stop_signal periodically
        timeval tv{1, 0};
        ::setsockopt(server_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        sockaddr_in addr{};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port        = htons(port_);

        if (::bind(server_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            std::cerr << "[-] Failed to bind port " << port_ << "\n";
            ::close(server_fd);
            return false;
        }

        if (::listen(server_fd, 64) < 0) {
            std::cerr << "[-] Failed to listen on port " << port_ << "\n";
            ::close(server_fd);
            return false;
        }

        std::cout << "[+] NexusCore HTTP/JSON dashboard server listening at http://localhost:" << port_ << "\n";
        std::cout << "    Press Ctrl+C to stop.\n\n";

        while (!stop_signal.load(std::memory_order_acquire)) {
            pollfd pfd{server_fd, POLLIN, 0};
            const int ready = ::poll(&pfd, 1, 200);
            if (ready <= 0) continue;
            sockaddr_in client_addr{};
            socklen_t client_len = sizeof(client_addr);
            const int client_fd = ::accept(server_fd, reinterpret_cast<sockaddr*>(&client_addr), &client_len);
            if (client_fd < 0) continue;
            handle_client(client_fd);
        }

        ::close(server_fd);
        return true;
    }
};

} // namespace nexus
