cmake_minimum_required(VERSION 3.20)

project(
    tradelytics-engine
    VERSION 0.1.0
    LANGUAGES CXX
)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(TRADELYTICS_BUILD_TESTS "Build unit tests" ON)
option(TRADELYTICS_BUILD_BENCHMARKS "Build benchmarks" ON)
option(TRADELYTICS_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(TRADELYTICS_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)
option(TRADELYTICS_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(TRADELYTICS_ENABLE_NATIVE_ARCH "Enable -march=native for Release builds" ON)

if(TRADELYTICS_ENABLE_ASAN AND TRADELYTICS_ENABLE_TSAN)
    message(FATAL_ERROR "TRADELYTICS_ENABLE_ASAN and TRADELYTICS_ENABLE_TSAN cannot be enabled simultaneously.")
endif()

add_library(tradelytics_options INTERFACE)
target_compile_features(tradelytics_options INTERFACE cxx_std_20)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(tradelytics_options INTERFACE
        -Wall
        -Wextra
        -Wpedantic
        -Wconversion
        -Wsign-conversion
        -Wshadow
        -Wnon-virtual-dtor
        $<$<CONFIG:Release>:-O3>
    )
    if(TRADELYTICS_ENABLE_NATIVE_ARCH)
        target_compile_options(tradelytics_options INTERFACE
            $<$<CONFIG:Release>:-march=native>
        )
    endif()
endif()

if(TRADELYTICS_ENABLE_ASAN)
    target_compile_options(tradelytics_options INTERFACE -fsanitize=address -fno-omit-frame-pointer)
    target_link_options(tradelytics_options INTERFACE -fsanitize=address)
endif()

if(TRADELYTICS_ENABLE_UBSAN)
    target_compile_options(tradelytics_options INTERFACE -fsanitize=undefined -fno-omit-frame-pointer)
    target_link_options(tradelytics_options INTERFACE -fsanitize=undefined)
endif()

if(TRADELYTICS_ENABLE_TSAN)
    target_compile_options(tradelytics_options INTERFACE -fsanitize=thread -fno-omit-frame-pointer)
    target_link_options(tradelytics_options INTERFACE -fsanitize=thread)
endif()

find_package(Threads REQUIRED)

add_library(tradelytics_lib STATIC
    src/core/version.cpp
    src/core/thread_utils.cpp
    src/core/cli.cpp
    src/market/messages.cpp
    src/market/synthetic_generator.cpp
    src/protocol/binary_protocol.cpp
    src/analytics/microstructure_analytics.cpp
    src/replay/market_data_replay.cpp
    src/benchmarking/performance_monitor.cpp
    src/benchmarking/benchmark_runner.cpp
)

target_include_directories(tradelytics_lib
    PUBLIC
        ${PROJECT_SOURCE_DIR}/include
)

target_link_libraries(tradelytics_lib
    PUBLIC
        tradelytics_options
        Threads::Threads
)

add_executable(tradelytics-engine
    src/main.cpp
)

target_link_libraries(tradelytics-engine
    PRIVATE
        tradelytics_lib
)

include(FetchContent)

if(TRADELYTICS_BUILD_TESTS)
    enable_testing()
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_Declare(
        googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG v1.15.2
    )
    FetchContent_MakeAvailable(googletest)

    add_executable(tradelytics_tests
        tests/smoke_test.cpp
        tests/market_messages_test.cpp
        tests/spsc_ring_buffer_test.cpp
        tests/mutex_ring_buffer_test.cpp
        tests/binary_protocol_test.cpp
        tests/synthetic_generator_test.cpp
        tests/pipeline_test.cpp
        tests/microstructure_analytics_test.cpp
        tests/replay_test.cpp
        tests/performance_monitor_test.cpp
        tests/benchmark_runner_test.cpp
        tests/concurrency_stress_test.cpp
        tests/cli_test.cpp
    )

    target_link_libraries(tradelytics_tests
        PRIVATE
            tradelytics_lib
            GTest::gtest_main
    )

    include(GoogleTest)
    gtest_discover_tests(tradelytics_tests)
endif()

if(TRADELYTICS_BUILD_BENCHMARKS)
    set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
    set(BENCHMARK_ENABLE_GTEST_TESTS OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(
        googlebenchmark
        GIT_REPOSITORY https://github.com/google/benchmark.git
        GIT_TAG v1.9.0
    )
    FetchContent_MakeAvailable(googlebenchmark)

    add_executable(tradelytics_benchmarks
        benchmarks/queue_and_protocol_bench.cpp
    )

    target_link_libraries(tradelytics_benchmarks
        PRIVATE
            tradelytics_lib
            benchmark::benchmark_main
    )

    add_executable(tradelytics_benchmark_suite
        benchmarks/benchmark_suite_main.cpp
    )

    target_link_libraries(tradelytics_benchmark_suite
        PRIVATE
            tradelytics_lib
    )
endif()