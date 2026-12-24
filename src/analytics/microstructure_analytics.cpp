#include "tradelytics/analytics/microstructure_analytics.hpp"

#include <stdexcept>

namespace tradelytics::analytics {

market::Price InstrumentAnalytics::spread_fixed() const noexcept {
    if (!has_quote || best_ask < best_bid) {
        return 0;
    }
    return best_ask - best_bid;
}

double InstrumentAnalytics::spread() const noexcept {
    return market::to_double_price(spread_fixed());
}

double InstrumentAnalytics::midprice() const noexcept {
    if (!has_quote) {
        return 0.0;
    }
    const double bid = market::to_double_price(best_bid);
    const double ask = market::to_double_price(best_ask);
    return 0.5 * (bid + ask);
}

double InstrumentAnalytics::relative_spread() const noexcept {
    const double mid = midprice();
    if (mid <= 0.0) {
        return 0.0;
    }
    return spread() / mid;
}

double InstrumentAnalytics::microprice() const noexcept {
    if (!has_quote) {
        return 0.0;
    }
    const double bid_qty = static_cast<double>(best_bid_quantity);
    const double ask_qty = static_cast<double>(best_ask_quantity);
    const double total_qty = bid_qty + ask_qty;
    if (total_qty <= 0.0) {
        return midprice();
    }
    const double bid = market::to_double_price(best_bid);
    const double ask = market::to_double_price(best_ask);
    return (bid * ask_qty + ask * bid_qty) / total_qty;
}

double InstrumentAnalytics::order_book_imbalance() const noexcept {
    if (!has_quote) {
        return 0.0;
    }
    const double bid_qty = static_cast<double>(best_bid_quantity);
    const double ask_qty = static_cast<double>(best_ask_quantity);
    const double total_qty = bid_qty + ask_qty;
    if (total_qty <= 0.0) {
        return 0.0;
    }
    return (bid_qty - ask_qty) / total_qty;
}

double InstrumentAnalytics::vwap() const noexcept {
    if (total_traded_volume == 0U) {
        return 0.0;
    }
    const long double denom =
        static_cast<long double>(total_traded_volume) *
        static_cast<long double>(market::kPriceScale);
    return static_cast<double>(cumulative_notional_fixed / denom);
}

MicrostructureEngine::MicrostructureEngine(std::size_t max_instrument_id)
    : instruments_(max_instrument_id + 1U) {
    if (max_instrument_id == 0U) {
        throw std::invalid_argument("MicrostructureEngine max_instrument_id must be at least 1");
    }
    for (std::size_t i = 0U; i < instruments_.size(); ++i) {
        instruments_[i].instrument_id = static_cast<market::InstrumentId>(i);
    }
}

void MicrostructureEngine::on_message(const market::MarketMessage& msg) noexcept {
    if (msg.instrument_id == 0U || msg.instrument_id >= instruments_.size()) {
        ++ignored_messages_;
        return;
    }

    InstrumentAnalytics& state = instruments_[msg.instrument_id];

    switch (msg.type) {
        case market::MessageType::Quote:
            state.has_quote = true;
            state.best_bid = msg.payload.quote.bid_price;
            state.best_ask = msg.payload.quote.ask_price;
            state.best_bid_quantity = msg.payload.quote.bid_quantity;
            state.best_ask_quantity = msg.payload.quote.ask_quantity;
            ++state.quote_count;
            ++state.total_messages;
            ++total_quotes_;
            ++total_messages_;
            break;

        case market::MessageType::Trade:
            state.has_trade = true;
            state.last_trade_price = msg.payload.trade.price;
            ++state.trade_count;
            state.total_traded_volume += msg.payload.trade.quantity;
            state.cumulative_notional_fixed +=
                static_cast<long double>(msg.payload.trade.price) *
                static_cast<long double>(msg.payload.trade.quantity);
            ++state.total_messages;
            ++total_trades_;
            total_traded_volume_ += msg.payload.trade.quantity;
            ++total_messages_;
            break;

        case market::MessageType::Snapshot:
            state.has_quote = true;
            state.best_bid = msg.payload.snapshot.bid_price;
            state.best_ask = msg.payload.snapshot.ask_price;
            state.best_bid_quantity = msg.payload.snapshot.bid_quantity;
            state.best_ask_quantity = msg.payload.snapshot.ask_quantity;
            if (msg.payload.snapshot.last_trade_price > 0) {
                state.last_trade_price = msg.payload.snapshot.last_trade_price;
            }
            ++state.snapshot_count;
            ++state.total_messages;
            ++total_snapshots_;
            ++total_messages_;
            break;

        case market::MessageType::Unknown:
        default:
            ++ignored_messages_;
            break;
    }
}

void MicrostructureEngine::reset() noexcept {
    for (std::size_t i = 0U; i < instruments_.size(); ++i) {
        instruments_[i] = InstrumentAnalytics{};
        instruments_[i].instrument_id = static_cast<market::InstrumentId>(i);
    }
    total_messages_ = 0U;
    total_trades_ = 0U;
    total_quotes_ = 0U;
    total_snapshots_ = 0U;
    total_traded_volume_ = 0U;
    ignored_messages_ = 0U;
}

bool MicrostructureEngine::has_instrument(market::InstrumentId instrument_id) const noexcept {
    return instrument_id > 0U && instrument_id < instruments_.size() &&
           instruments_[instrument_id].total_messages > 0U;
}

const InstrumentAnalytics& MicrostructureEngine::instrument(
    market::InstrumentId instrument_id) const {
    if (instrument_id == 0U || instrument_id >= instruments_.size()) {
        throw std::out_of_range("Instrument ID out of configured bounds");
    }
    return instruments_[instrument_id];
}

std::vector<InstrumentAnalytics> MicrostructureEngine::active_instruments() const {
    std::vector<InstrumentAnalytics> active;
    for (std::size_t i = 1U; i < instruments_.size(); ++i) {
        if (instruments_[i].total_messages > 0U) {
            active.push_back(instruments_[i]);
        }
    }
    return active;
}

std::uint64_t MicrostructureEngine::total_messages() const noexcept {
    return total_messages_;
}

std::uint64_t MicrostructureEngine::total_trades() const noexcept {
    return total_trades_;
}

std::uint64_t MicrostructureEngine::total_traded_volume() const noexcept {
    return total_traded_volume_;
}

std::uint64_t MicrostructureEngine::ignored_messages() const noexcept {
    return ignored_messages_;
}

double MicrostructureEngine::message_rate_per_sec(core::TimestampNs elapsed_ns) const noexcept {
    if (elapsed_ns == 0U || total_messages_ == 0U) {
        return 0.0;
    }
    return (static_cast<double>(total_messages_) * 1e9) / static_cast<double>(elapsed_ns);
}

GlobalAnalyticsSummary MicrostructureEngine::summary(
    core::TimestampNs elapsed_ns) const noexcept {
    std::size_t active_count = 0U;
    for (std::size_t i = 1U; i < instruments_.size(); ++i) {
        if (instruments_[i].total_messages > 0U) {
            ++active_count;
        }
    }

    return GlobalAnalyticsSummary{
        total_messages_,
        total_trades_,
        total_quotes_,
        total_snapshots_,
        total_traded_volume_,
        ignored_messages_,
        active_count,
        message_rate_per_sec(elapsed_ns)};
}

}