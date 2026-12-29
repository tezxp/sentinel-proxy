#!/usr/bin/env bash
# Builds and tests SentinelProxy in the three verification configurations
# (ASan+UBSan, TSan, Release -O3), then runs the load benchmark.
#
#   scripts/verify.sh            # everything
#   SKIP_BENCH=1 scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JOBS="${JOBS:-$(nproc)}"
GEN=()
if command -v ninja >/dev/null 2>&1; then GEN=(-G Ninja); fi

run_config() {
    local name="$1"; shift
    echo "==== [$name] configure + build"
    cmake -S "$ROOT" -B "$ROOT/build/$name" "${GEN[@]}" "$@" >/dev/null
    cmake --build "$ROOT/build/$name" -j "$JOBS"
    echo "==== [$name] ctest"
    (cd "$ROOT/build/$name" && ctest --output-on-failure -j "$JOBS")
}

export ASAN_OPTIONS="detect_leaks=1:detect_stack_use_after_return=1:strict_string_checks=1"
export UBSAN_OPTIONS="print_stacktrace=1:halt_on_error=1"
export TSAN_OPTIONS="halt_on_error=1:second_deadlock_stack=1"

run_config asan    -DCMAKE_BUILD_TYPE=Debug   -DENABLE_ASAN=ON -DENABLE_UBSAN=ON
run_config tsan    -DCMAKE_BUILD_TYPE=Debug   -DENABLE_TSAN=ON
run_config release -DCMAKE_BUILD_TYPE=Release

if [[ -z "${SKIP_BENCH:-}" ]]; then
    echo "==== load_bench (Release)"
    "$ROOT/build/release/load_bench" --markdown
fi
