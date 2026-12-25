#include <iostream>
#include <string>
#include <vector>

#include "tradelytics/core/cli.hpp"

int main(int argc, char** argv) {
    std::vector<std::string> args;
    if (argc > 1) {
        args.reserve(static_cast<std::size_t>(argc - 1));
        for (int i = 1; i < argc; ++i) {
            args.emplace_back(argv[i]);
        }
    }

    const tradelytics::core::CliParseResult parsed =
        tradelytics::core::parse_cli_args(args);
    if (!parsed.ok) {
        std::cerr << "Error: " << parsed.error_message << "\n\n"
                  << tradelytics::core::cli_usage();
        return 1;
    }

    return tradelytics::core::run_cli(parsed.options, std::cout, std::cerr);
}