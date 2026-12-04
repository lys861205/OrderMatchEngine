cmake_minimum_required(VERSION 3.20)
project(OrderMatch VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

add_library(orderbook_core INTERFACE)
target_include_directories(orderbook_core INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_compile_options(orderbook_core INTERFACE
    -Wall -Wextra -Wpedantic
    $<$<CONFIG:Release>:-O3>
)

add_executable(orderbook_demo src/main.cpp)
target_link_libraries(orderbook_demo PRIVATE orderbook_core)

add_executable(orderbook_tests tests/test_order_book.cpp)
target_link_libraries(orderbook_tests PRIVATE orderbook_core)

add_executable(orderbook_bench bench/bench_order_book.cpp)
target_link_libraries(orderbook_bench PRIVATE orderbook_core)

add_executable(ordermatch_gateway src/gateway_main.cpp)
target_link_libraries(ordermatch_gateway PRIVATE orderbook_core)

add_executable(router_ws_tests tests/test_router_ws.cpp)
target_link_libraries(router_ws_tests PRIVATE orderbook_core)

enable_testing()
add_test(NAME OrderBookUnitTests COMMAND orderbook_tests)
add_test(NAME RouterWebSocketTests COMMAND router_ws_tests)
