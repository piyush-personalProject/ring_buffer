#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>

#include "Portfolio.h"
#include "RingBuffer.h"

// A market data event carried from the producer thread to the portfolio
// consumer thread through the SPSC ring buffer.
struct MarketTick {
    std::uint64_t sequence = 0;
    std::string symbol;
    double price = 0.0;
};

struct PnlSnapshot {
    std::uint64_t sequence = 0;
    double market_value = 0.0;
    double unrealised_pnl = 0.0;
};

inline constexpr std::size_t kMarketTickCapacity = 1024;
using MarketTickQueue = RingBuffer<MarketTick, kMarketTickCapacity>;

// Consumer-side adapter: drains ticks from the ring buffer, records the latest
// price per symbol, and emits mark-to-market market value and unrealised PnL.
// Only the consumer thread may call consumeOne().
class PortfolioPnlConsumer {
public:
    PortfolioPnlConsumer(const Portfolio& portfolio, MarketTickQueue& ticks) noexcept
        : portfolio_(portfolio), ticks_(ticks) {}

    std::optional<PnlSnapshot> consumeOne() {
        auto tick = ticks_.pop();
        if (!tick) {
            return std::nullopt;
        }

        prices_[tick->symbol] = tick->price;
        return PnlSnapshot{
            tick->sequence,
            portfolio_.total_value(prices_),
            portfolio_.total_unrealised_pnl(prices_),
        };
    }

    const Portfolio::PriceMap& prices() const noexcept { return prices_; }

private:
    const Portfolio& portfolio_;
    MarketTickQueue& ticks_;
    Portfolio::PriceMap prices_;
};
