cmake_minimum_required(VERSION 3.20)
project(OrderMatch VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# NuRaft (built from third_party/NuRaft with standalone Asio)
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(DISABLE_SSL 1 CACHE BOOL "" FORCE)
set(ASIO_INCLUDE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/third_party/asio/asio/include" CACHE PATH "" FORCE)
add_subdirectory(third_party/NuRaft EXCLUDE_FROM_ALL)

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

add_executable(ordermatch_raft_node src/raft_node_main.cpp)
target_include_directories(ordermatch_raft_node SYSTEM PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/NuRaft/include
    ${ASIO_INCLUDE_DIR}
)
target_link_libraries(ordermatch_raft_node PRIVATE orderbook_core NuRaft::static_lib)
target_compile_definitions(ordermatch_raft_node PRIVATE ASIO_STANDALONE)

add_executable(router_ws_tests tests/test_router_ws.cpp)
target_link_libraries(router_ws_tests PRIVATE orderbook_core)

add_executable(nuraft_cluster_tests tests/test_nuraft_cluster.cpp)
target_include_directories(nuraft_cluster_tests SYSTEM PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/NuRaft/include
    ${ASIO_INCLUDE_DIR}
)
target_link_libraries(nuraft_cluster_tests PRIVATE orderbook_core NuRaft::static_lib)
target_compile_definitions(nuraft_cluster_tests PRIVATE ASIO_STANDALONE)

enable_testing()
add_test(NAME OrderBookUnitTests COMMAND orderbook_tests)
add_test(NAME RouterWebSocketTests COMMAND router_ws_tests)
add_test(NAME NuRaftClusterTests COMMAND nuraft_cluster_tests)
