#include <array>
#include <atomic>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <memory>
#include <thread>

#include "PortfolioPnlConsumer.h"

int main() {
    Portfolio portfolio;
    portfolio.add(std::make_unique<Position>(Position{"TQQQ", 100.0, 56.55}));
    portfolio.add(std::make_unique<Position>(Position{"SOXL", -50.0, 62.59}));

    MarketTickQueue ticks;
    PortfolioPnlConsumer consumer(portfolio, ticks);
    std::atomic<bool> producerDone{false};

    const std::array<MarketTick, 5> tape{{
        {1, "TQQQ", 53.72},
        {2, "SOXL", 40.05},
        {3, "TQQQ", 55.00},
        {4, "SOXL", 70.00},
        {5, "GLD", 180.00}, // no position; PnL snapshot is unchanged
    }};

    std::thread producer([&] {
        for (const auto& tick : tape) {
            while (!ticks.push(tick)) {
                std::this_thread::yield();
            }
        }
        producerDone.store(true, std::memory_order_release);
    });

    auto printSnapshot = [](const PnlSnapshot& snapshot) {
        std::cout << "seq=" << snapshot.sequence
                  << "  market_value=" << std::fixed << std::setprecision(2)
                  << snapshot.market_value
                  << "  unrealised_pnl=" << snapshot.unrealised_pnl << '\n';
    };

    std::thread consumerThread([&] {
        while (true) {
            if (auto snapshot = consumer.consumeOne()) {
                printSnapshot(*snapshot);
                continue;
            }
            if (producerDone.load(std::memory_order_acquire)) {
                while (auto snapshot = consumer.consumeOne()) {
                    printSnapshot(*snapshot);
                }
                break;
            }
            std::this_thread::yield();
        }
    });

    producer.join();
    consumerThread.join();
    return 0;
}
