#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <thread>
#include <utility>

#include "Portfolio.h"
#include "PortfolioPnlConsumer.h"

TEST(PositionTest, MarketValue) {
    const Position position{"TQQQ", 100.0, 56.55};
    EXPECT_DOUBLE_EQ(position.market_value(53.72), 5372.0);
}

TEST(PositionTest, UnrealisedPnlLoss) {
    const Position position{"TQQQ", 100.0, 56.55};
    EXPECT_NEAR(position.unrealised_pnl(53.72), -283.0, 1e-9);
}

TEST(PositionTest, ShortPnlProfit) {
    const Position position{"SOXL", -50.0, 62.59};
    EXPECT_NEAR(position.unrealised_pnl(40.05), 1127.0, 1e-9);
}

TEST(PortfolioTest, TotalSkipsMissingPrice) {
    Portfolio portfolio;
    portfolio.add(std::make_unique<Position>(Position{"TQQQ", 100.0, 56.55}));
    portfolio.add(std::make_unique<Position>(Position{"SOXL", 50.0, 62.59}));
    EXPECT_DOUBLE_EQ(portfolio.total_value({{"TQQQ", 53.72}}), 5372.0);
    EXPECT_NEAR(portfolio.total_unrealised_pnl({{"TQQQ", 53.72}}), -283.0, 1e-9);
}

TEST(PortfolioTest, Empty) {
    const Portfolio portfolio;
    EXPECT_EQ(portfolio.size(), 0u);
    EXPECT_EQ(portfolio.find("TQQQ"), nullptr);
    EXPECT_DOUBLE_EQ(portfolio.total_value({}), 0.0);
    EXPECT_DOUBLE_EQ(portfolio.total_unrealised_pnl({}), 0.0);
}

TEST(PortfolioTest, MoveTransfersOwnership) {
    Portfolio portfolio;
    portfolio.add(std::make_unique<Position>(Position{"TQQQ", 100.0, 56.55}));
    Portfolio moved = std::move(portfolio);
    EXPECT_EQ(moved.size(), 1u);
    portfolio = Portfolio{};
    EXPECT_EQ(portfolio.size(), 0u);
}

TEST(PortfolioTest, FindMissing) {
    const Portfolio portfolio;
    EXPECT_EQ(portfolio.find("GLD"), nullptr);
}

TEST(PortfolioPnlConsumerTest, EmptyQueueReturnsNoSnapshot) {
    const Portfolio portfolio;
    MarketTickQueue ticks;
    PortfolioPnlConsumer consumer(portfolio, ticks);

    EXPECT_EQ(consumer.consumeOne(), std::nullopt);
    EXPECT_TRUE(consumer.prices().empty());
}

TEST(PortfolioPnlConsumerTest, UpdatesMarketValueAndPnlAsTicksArrive) {
    Portfolio portfolio;
    portfolio.add(std::make_unique<Position>(Position{"TQQQ", 100.0, 56.55}));
    portfolio.add(std::make_unique<Position>(Position{"SOXL", -50.0, 62.59}));

    MarketTickQueue ticks;
    PortfolioPnlConsumer consumer(portfolio, ticks);

    ASSERT_TRUE(ticks.push(MarketTick{1, "TQQQ", 53.72}));
    auto first = consumer.consumeOne();
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->sequence, 1u);
    EXPECT_NEAR(first->market_value, 5372.0, 1e-9);
    EXPECT_NEAR(first->unrealised_pnl, -283.0, 1e-9);

    ASSERT_TRUE(ticks.push(MarketTick{2, "SOXL", 40.05}));
    auto second = consumer.consumeOne();
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->sequence, 2u);
    EXPECT_NEAR(second->market_value, 3369.5, 1e-9);
    EXPECT_NEAR(second->unrealised_pnl, 844.0, 1e-9);

    EXPECT_DOUBLE_EQ(consumer.prices().at("TQQQ"), 53.72);
    EXPECT_DOUBLE_EQ(consumer.prices().at("SOXL"), 40.05);
}

TEST(PortfolioPnlConsumerTest, UnknownSymbolDoesNotChangeTotals) {
    Portfolio portfolio;
    portfolio.add(std::make_unique<Position>(Position{"TQQQ", 100.0, 56.55}));

    MarketTickQueue ticks;
    PortfolioPnlConsumer consumer(portfolio, ticks);

    ASSERT_TRUE(ticks.push(MarketTick{1, "TQQQ", 53.72}));
    ASSERT_TRUE(consumer.consumeOne().has_value());

    ASSERT_TRUE(ticks.push(MarketTick{2, "GLD", 180.0}));
    auto snapshot = consumer.consumeOne();
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(snapshot->sequence, 2u);
    EXPECT_NEAR(snapshot->market_value, 5372.0, 1e-9);
    EXPECT_NEAR(snapshot->unrealised_pnl, -283.0, 1e-9);
    EXPECT_DOUBLE_EQ(consumer.prices().at("GLD"), 180.0);
}

TEST(PortfolioPnlConsumerTest, NewPriceReplacesOldPrice) {
    Portfolio portfolio;
    portfolio.add(std::make_unique<Position>(Position{"TQQQ", 10.0, 90.0}));

    MarketTickQueue ticks;
    PortfolioPnlConsumer consumer(portfolio, ticks);

    ASSERT_TRUE(ticks.push(MarketTick{1, "TQQQ", 100.0}));
    ASSERT_TRUE(consumer.consumeOne().has_value());

    ASSERT_TRUE(ticks.push(MarketTick{2, "TQQQ", 110.0}));
    auto snapshot = consumer.consumeOne();
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_NEAR(snapshot->market_value, 1100.0, 1e-9);
    EXPECT_NEAR(snapshot->unrealised_pnl, 200.0, 1e-9);
}

TEST(PortfolioPnlConsumerTest, ThreadedProducerFeedsConsumerInOrder) {
    constexpr std::uint64_t kTicks = 5'000;

    Portfolio portfolio;
    portfolio.add(std::make_unique<Position>(Position{"TQQQ", 10.0, 90.0}));

    MarketTickQueue ticks;
    PortfolioPnlConsumer consumer(portfolio, ticks);
    std::atomic<bool> producerDone{false};

    std::uint64_t snapshotCount = 0;
    bool sequencesOk = true;
    PnlSnapshot last{};

    std::thread producer([&] {
        for (std::uint64_t i = 0; i < kTicks; ++i) {
            const double price = 100.0 + static_cast<double>(i) * 0.01;
            while (!ticks.push(MarketTick{i, "TQQQ", price})) {
                std::this_thread::yield();
            }
        }
        producerDone.store(true, std::memory_order_release);
    });

    std::thread consumerThread([&] {
        auto handle = [&](const PnlSnapshot& snapshot) {
            if (snapshot.sequence != snapshotCount) {
                sequencesOk = false;
            }
            last = snapshot;
            ++snapshotCount;
        };

        while (true) {
            if (auto snapshot = consumer.consumeOne()) {
                handle(*snapshot);
                continue;
            }
            if (producerDone.load(std::memory_order_acquire)) {
                while (auto snapshot = consumer.consumeOne()) {
                    handle(*snapshot);
                }
                break;
            }
            std::this_thread::yield();
        }
    });

    producer.join();
    consumerThread.join();

    EXPECT_TRUE(sequencesOk);
    ASSERT_EQ(snapshotCount, kTicks);
    EXPECT_EQ(last.sequence, kTicks - 1);
    EXPECT_NEAR(last.market_value, 1499.9, 1e-9);
    EXPECT_NEAR(last.unrealised_pnl, 599.9, 1e-9);
    EXPECT_TRUE(ticks.empty());
}
