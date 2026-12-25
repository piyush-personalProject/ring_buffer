#pragma once

#include <string>

struct Position {
    std::string symbol;
    double quantity = 0.0;
    double avg_price = 0.0;

    double market_value(double price) const noexcept {
        return quantity * price;
    }

    double unrealised_pnl(double price) const noexcept {
        return quantity * (price - avg_price);
    }
};
