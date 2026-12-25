#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "Position.h"

// Small mark-to-market portfolio used by the PnL consumer example.
// Adapted from the earlier cpp1/Portfolio.h project and made self-contained
// for this repository.
class Portfolio {
public:
    using PriceMap = std::unordered_map<std::string, double>;

    void add(std::unique_ptr<Position> pos) {
        positions_.push_back(std::move(pos));
    }

    std::size_t size() const noexcept { return positions_.size(); }

    double total_value(const PriceMap& prices) const {
        double total = 0.0;
        for (const auto& position : positions_) {
            if (const auto it = prices.find(position->symbol); it != prices.end()) {
                total += position->market_value(it->second);
            }
        }
        return total;
    }

    double total_unrealised_pnl(const PriceMap& prices) const {
        double total = 0.0;
        for (const auto& position : positions_) {
            if (const auto it = prices.find(position->symbol); it != prices.end()) {
                total += position->unrealised_pnl(it->second);
            }
        }
        return total;
    }

    const Position* find(const std::string& symbol) const noexcept {
        for (const auto& position : positions_) {
            if (position->symbol == symbol) {
                return position.get();
            }
        }
        return nullptr;
    }

private:
    std::vector<std::unique_ptr<Position>> positions_;
};
