#include "tradelytics/core/version.hpp"

namespace tradelytics::core {

std::string_view engine_name() noexcept {
    return "tradelytics-engine";
}

std::string_view engine_version() noexcept {
    return "0.1.0";
}

}
