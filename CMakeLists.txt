cmake_minimum_required(VERSION 3.24)
project(ring_buffer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

include(FetchContent)
FetchContent_Declare(googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.zip
)
FetchContent_MakeAvailable(googletest)
enable_testing()

include(GoogleTest)
find_package(Threads REQUIRED)

add_library(ring_buffer INTERFACE)
target_include_directories(ring_buffer INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_options(ring_buffer INTERFACE -Wall -Wextra -Wpedantic)

add_executable(ring_buffer_tests
        tests/test_ring_buffer.cpp
        tests/test_portfolio.cpp
)
target_link_libraries(ring_buffer_tests PRIVATE ring_buffer Threads::Threads GTest::gtest_main)
gtest_discover_tests(ring_buffer_tests)

# Benchmarks are built twice so the padded and unpadded layouts can be compared
# without recompiling: RING_BUFFER_CACHE_LINE_BYTES=64 vs 0.
add_executable(ring_buffer_bench benchmarks/benchmark_main.cpp)
target_link_libraries(ring_buffer_bench PRIVATE ring_buffer Threads::Threads)
target_compile_options(ring_buffer_bench PRIVATE -O3)

add_executable(ring_buffer_bench_unpadded benchmarks/benchmark_main.cpp)
target_link_libraries(ring_buffer_bench_unpadded PRIVATE ring_buffer Threads::Threads)
target_compile_definitions(ring_buffer_bench_unpadded PRIVATE RING_BUFFER_CACHE_LINE_BYTES=0)
target_compile_options(ring_buffer_bench_unpadded PRIVATE -O3)

add_executable(portfolio_pnl_demo examples/portfolio_pnl_demo.cpp)
target_link_libraries(portfolio_pnl_demo PRIVATE ring_buffer Threads::Threads)
