cmake_minimum_required(VERSION 3.20)
project(OrderMatch VERSION 1.0.0 LANGUAGES C CXX)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

find_package(Threads REQUIRED)

# nlohmann/json (third_party/json)
set(JSON_BuildTests OFF CACHE BOOL "" FORCE)
set(JSON_Install OFF CACHE BOOL "" FORCE)
set(JSON_SystemInclude ON CACHE BOOL "" FORCE)
add_subdirectory(third_party/json EXCLUDE_FROM_ALL)

# uSockets + uWebSockets (third_party/uWebSockets)
file(GLOB USOCKETS_SOURCES CONFIGURE_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/third_party/uWebSockets/uSockets/src/*.c"
    "${CMAKE_CURRENT_SOURCE_DIR}/third_party/uWebSockets/uSockets/src/eventing/*.c"
    "${CMAKE_CURRENT_SOURCE_DIR}/third_party/uWebSockets/uSockets/src/crypto/*.c"
    "${CMAKE_CURRENT_SOURCE_DIR}/third_party/uWebSockets/uSockets/src/io_uring/*.c"
)
add_library(usockets STATIC ${USOCKETS_SOURCES})
target_include_directories(usockets SYSTEM PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/uWebSockets/uSockets/src
)
target_compile_definitions(usockets PUBLIC LIBUS_NO_SSL)
target_compile_options(usockets PRIVATE -w $<$<CONFIG:Release>:-O3>)

add_library(uwebsockets INTERFACE)
target_include_directories(uwebsockets SYSTEM INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/uWebSockets/src
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/uWebSockets/uSockets/src
)
target_compile_definitions(uwebsockets INTERFACE LIBUS_NO_SSL UWS_NO_ZLIB)
target_link_libraries(uwebsockets INTERFACE usockets Threads::Threads)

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
target_link_libraries(orderbook_core INTERFACE nlohmann_json::nlohmann_json)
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
target_link_libraries(ordermatch_gateway PRIVATE orderbook_core uwebsockets)

add_executable(ordermatch_raft_node src/raft_node_main.cpp)
target_include_directories(ordermatch_raft_node SYSTEM PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/NuRaft/include
    ${ASIO_INCLUDE_DIR}
)
target_link_libraries(ordermatch_raft_node PRIVATE orderbook_core uwebsockets NuRaft::static_lib)
target_compile_definitions(ordermatch_raft_node PRIVATE ASIO_STANDALONE)

add_executable(router_ws_tests tests/test_router_ws.cpp)
target_link_libraries(router_ws_tests PRIVATE orderbook_core uwebsockets)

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
