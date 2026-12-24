#!/usr/bin/env bash
set -euo pipefail

echo "=== [1/2] Configuring & Building ASan + UBSan ==="
cmake -S . -B build-asan-ubsan -G Ninja \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DTRADELYTICS_BUILD_TESTS=ON \
    -DTRADELYTICS_BUILD_BENCHMARKS=OFF \
    -DTRADELYTICS_ENABLE_ASAN=ON \
    -DTRADELYTICS_ENABLE_UBSAN=ON \
    -DTRADELYTICS_ENABLE_TSAN=OFF
cmake --build build-asan-ubsan -j

echo "=== Running ASan + UBSan Test Suite ==="
ASAN_OPTIONS="detect_leaks=1:halt_on_error=1:abort_on_error=1" \
UBSAN_OPTIONS="print_stacktrace=1:halt_on_error=1" \
ctest --test-dir build-asan-ubsan --output-on-failure

echo ""
echo "=== [2/2] Configuring & Building TSan ==="
cmake -S . -B build-tsan -G Ninja \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DTRADELYTICS_BUILD_TESTS=ON \
    -DTRADELYTICS_BUILD_BENCHMARKS=OFF \
    -DTRADELYTICS_ENABLE_ASAN=OFF \
    -DTRADELYTICS_ENABLE_UBSAN=OFF \
    -DTRADELYTICS_ENABLE_TSAN=ON
cmake --build build-tsan -j

echo "=== Running TSan Test Suite ==="
TSAN_OPTIONS="halt_on_error=1:second_deadlock_stack=1" \
ctest --test-dir build-tsan --output-on-failure

echo ""
echo "All sanitizer builds passed cleanly."