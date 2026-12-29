cmake_minimum_required(VERSION 3.20)

project(SentinelProxy
    VERSION 1.0.0
    DESCRIPTION "High-concurrency L7 HTTP/1.1 reverse proxy"
    LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(ENABLE_ASAN  "Build with AddressSanitizer"            OFF)
option(ENABLE_UBSAN "Build with UndefinedBehaviorSanitizer"  OFF)
option(ENABLE_TSAN  "Build with ThreadSanitizer"             OFF)
option(SENTINEL_BUILD_TESTS "Build the GoogleTest suites"    ON)
option(SENTINEL_BUILD_BENCH "Build the load benchmark"       ON)

if(ENABLE_TSAN AND (ENABLE_ASAN OR ENABLE_UBSAN))
    message(FATAL_ERROR "ENABLE_TSAN cannot be combined with ENABLE_ASAN/ENABLE_UBSAN")
endif()

# Release builds use -O3 explicitly (CMake's default is already -O3 for GCC/Clang,
# but we pin it so the benchmark configuration is unambiguous).
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")

find_package(Threads REQUIRED)
include(FetchContent)

# ---------------------------------------------------------------- dependencies
FetchContent_Declare(asio
    GIT_REPOSITORY https://github.com/chriskohlhoff/asio.git
    GIT_TAG        asio-1-36-0
    GIT_SHALLOW    TRUE)
# Asio has no top-level CMakeLists.txt, so MakeAvailable only populates sources.
FetchContent_MakeAvailable(asio)

add_library(sentinel_asio INTERFACE)
target_include_directories(sentinel_asio SYSTEM INTERFACE ${asio_SOURCE_DIR}/asio/include)
target_compile_definitions(sentinel_asio INTERFACE ASIO_STANDALONE ASIO_NO_DEPRECATED)
target_link_libraries(sentinel_asio INTERFACE Threads::Threads)

# --------------------------------------------------------------- sanitizers
set(SENTINEL_SANITIZER_FLAGS "")
if(ENABLE_ASAN)
    list(APPEND SENTINEL_SANITIZER_FLAGS -fsanitize=address)
endif()
if(ENABLE_UBSAN)
    list(APPEND SENTINEL_SANITIZER_FLAGS -fsanitize=undefined -fno-sanitize-recover=undefined)
endif()
if(ENABLE_TSAN)
    list(APPEND SENTINEL_SANITIZER_FLAGS -fsanitize=thread)
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        # GCC >= 12 warns (-Wtsan) that std::atomic_thread_fence is not modelled
        # by TSan. Our code uses no fences; Asio's ref-count and fenced-block
        # helpers do. The warning is informational, so silence it for TSan
        # builds rather than letting -Werror reject Asio's headers.
        add_compile_options(-Wno-tsan)
    endif()
endif()
if(SENTINEL_SANITIZER_FLAGS)
    list(APPEND SENTINEL_SANITIZER_FLAGS -fno-omit-frame-pointer -g)
    # Apply globally so GoogleTest and Asio code are instrumented consistently.
    add_compile_options(${SENTINEL_SANITIZER_FLAGS})
    add_link_options(${SENTINEL_SANITIZER_FLAGS})
endif()

# Strict warnings for first-party targets only.
set(SENTINEL_WARNINGS -Wall -Wextra -Wpedantic -Werror)

# ------------------------------------------------------------------ library
add_library(sentinel_core STATIC
    src/http/http_parser.cpp
    src/balancer/upstream_pool.cpp
    src/resilience/rate_limiter.cpp
    src/resilience/circuit_breaker.cpp
    src/metrics/ring_metrics.cpp
    src/proxy/proxy_server.cpp)
target_include_directories(sentinel_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(sentinel_core PUBLIC sentinel_asio)
target_compile_options(sentinel_core PRIVATE ${SENTINEL_WARNINGS})

add_executable(sentinel_proxy src/main.cpp)
target_link_libraries(sentinel_proxy PRIVATE sentinel_core)
target_compile_options(sentinel_proxy PRIVATE ${SENTINEL_WARNINGS})

# -------------------------------------------------------------------- tests
if(SENTINEL_BUILD_TESTS)
    enable_testing()
    FetchContent_Declare(googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG        v1.17.0
        GIT_SHALLOW    TRUE)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
    include(GoogleTest)

    foreach(test_name test_http_parser test_rate_limiter test_circuit_breaker test_proxy_integration)
        add_executable(${test_name} tests/${test_name}.cpp)
        target_include_directories(${test_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests)
        target_link_libraries(${test_name} PRIVATE sentinel_core GTest::gtest_main)
        target_compile_options(${test_name} PRIVATE ${SENTINEL_WARNINGS})
        gtest_discover_tests(${test_name} DISCOVERY_TIMEOUT 60 PROPERTIES TIMEOUT 120)
    endforeach()
endif()

# -------------------------------------------------------------------- bench
if(SENTINEL_BUILD_BENCH)
    add_executable(load_bench bench/load_bench.cpp)
    target_include_directories(load_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests)
    target_link_libraries(load_bench PRIVATE sentinel_core)
    target_compile_options(load_bench PRIVATE ${SENTINEL_WARNINGS})
endif()
