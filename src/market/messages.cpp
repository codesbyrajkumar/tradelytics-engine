#include "tradelytics/market/messages.hpp"

namespace tradelytics::market {

bool is_valid_message(const MarketMessage& msg) noexcept {
    if (msg.instrument_id == 0U) {
        return false;
    }

    switch (msg.type) {
        case MessageType::Trade:
            return msg.payload.trade.price > 0 && msg.payload.trade.quantity > 0U &&
                   msg.payload.trade.aggressor_side != Side::Unknown;
        case MessageType::Quote:
            return msg.payload.quote.bid_price > 0 && msg.payload.quote.ask_price > 0 &&
                   msg.payload.quote.bid_price <= msg.payload.quote.ask_price &&
                   msg.payload.quote.bid_quantity > 0U && msg.payload.quote.ask_quantity > 0U;
        case MessageType::Snapshot:
            return msg.payload.snapshot.bid_price > 0 && msg.payload.snapshot.ask_price > 0 &&
                   msg.payload.snapshot.bid_price <= msg.payload.snapshot.ask_price &&
                   msg.payload.snapshot.last_trade_price >= 0;
        case MessageType::Unknown:
        default:
            return false;
    }
}

}