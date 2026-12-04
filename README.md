# OrderMatch

基于经典文章 **《How to Build a Fast Limit Order Book》** 原则实现的 **C++20 高性能交易撮合引擎、路由定序层与 NuRaft 共识集群**。

---

## 核心特性

- **严格价格时间优先（Price-Time Priority）**：
  - 买盘按价格从高到低、卖盘按价格从低到高排序，同一价格档位内严格按照先进先出（FIFO）顺序撮合。
- **三层复合数据结构**：
  - **价格优先层**：`std::map` 有序价格树 + 缓存最优买卖价指针（`highestBuy_` / `lowestSell_`，$O(1)$ 访问盘口最优价）+ 价格哈希映射（$O(1)$ 定位已有价格档位）。
  - **时间队列层**：每个价格档位（`Limit`）内部采用**侵入式双向链表**，零额外节点分配。
  - **订单索引层**：`orderMap_`（`OrderId -> Order*`）结合双向链表摘除，实现严格 **$O(1)$ 撤单**。
- **零热路径堆内存分配**：
  - 自研分块预分配对象池 [`ObjectPool`](include/orderbook/object_pool.hpp)，确保 `Order` / `Limit` 节点分配回收 $O(1)$ 且指针稳定。
- **CPU 缓存友好 & 定点数整数化**：
  - `Order`、`Limit`、`OrderBookEvent`、`ShardCommand` 与 `ShardEvent` 均采用 `alignas(64)` 缓存行对齐；价格与数量统一使用 `uint64_t` 定点数（Tick / Lot），避免浮点精度问题。
- **完整订单类型、生效时间与三分支改单**：
  - **限价单（`Limit`）** & **市价单（`Market`）**（市价单绝不入簿，流动性耗尽时余量自动撤单）。
  - **`GTC`**、**`IOC`**、**`FOK`**、**`PostOnly`**（只做 Maker，交叉则直接撤单）。
  - **`modifyOrder`**：支持同价缩量（$O(1)$ 原地修改，**保留队列位置**）、同价增量（$O(1)$ 移至同档位队尾，失去原队位）与改价（原子撤旧重提）。
- **无锁 SPSC RingBuffer & 多分片路由定序层**：
  - [`RouterSequencer`](include/router/router_sequencer.hpp) 按 `Symbol` 路由到多个单线程 [`MatchingShard`](include/router/matching_shard.hpp)，分配单调 `SequenceId`，并通过 [`SpscRingBuffer`](include/common/ring_buffer.hpp) 无锁投递与终态路由自动清理。
- **NuRaft 共识集群（高可用热备 & 自动选主）**：
  - 集成 eBay **NuRaft** + 独立 **Asio**（以 Git Submodule 管理于 `third_party/`），通过 [`OrderBookStateMachine`](include/consensus/orderbook_state_machine.hpp) 实现 Leader 对外吐事件、Follower 静默同步热备盘口、Leader 宕机后亚秒级自动选主接管。
- **零依赖原生 WebSocket 网关 & 测试控制台**：
  - [`WsGatewayT`](include/router/ws_gateway.hpp) 基于 POSIX `poll()` + 内置 SHA-1/Base64 实现标准 RFC 6455 WebSocket 服务端，精准将成交与状态事件推送给对应的 Maker 和 Taker 客户端。
  - 提供单账户浏览器测试页 [`web/index.html`](web/index.html)（支持多开标签页模拟对手盘撮合）。

---

## 项目结构

```text
OrderMatch/
├── CMakeLists.txt
├── .gitmodules
├── README.md
├── include/
│   ├── common/                       # 公共基础定义（撮合、路由、共识共用）
│   │   ├── types.hpp                 # 定点数类型、订单/成交/改单/撤单结构体、SymbolId
│   │   └── ring_buffer.hpp           # 无锁 SPSC RingBuffer 模板
│   ├── orderbook/                    # 撮合引擎核心模块
│   │   ├── object_pool.hpp           # 分块预分配对象池（O(1) 分配回收、指针稳定）
│   │   ├── order.hpp                 # 64 字节对齐 Order 节点与 Limit 价格档位（侵入式双向链表）
│   │   ├── order_book.hpp            # OrderBook 核心撮合引擎与 OrderBookListener concept
│   │   ├── types.hpp                 # 兼容转发至 common/types.hpp
│   │   └── ring_buffer.hpp           # OrderBookEvent & RingBufferListener
│   ├── router/                       # 独立路由定序与 WebSocket 网关模块
│   │   ├── json_codec.hpp            # 零依赖轻量 JSON 请求解析 & 事件序列化
│   │   ├── matching_shard.hpp        # 单线程撮合分片（托管多 Symbol OrderBook）
│   │   ├── router_sequencer.hpp      # 按 Symbol 路由 + 单调 SequenceId 定序 + 终态路由清理
│   │   └── ws_gateway.hpp            # 零依赖 POSIX + RFC 6455 WebSocket 服务端模板
│   └── consensus/                    # NuRaft 共识集群模块
│       ├── orderbook_state_machine.hpp # NuRaft 状态机（Leader 吐事件 / Follower 静默热备）
│       ├── raft_state_mgr.hpp        # 集群配置与内存日志存储（InMemoryLogStore）
│       ├── raft_matching_node.hpp    # NuRaft 节点生命周期与 proposeCommand 封装
│       └── raft_command_router.hpp   # 客户端指令到 Raft 共识节点的路由适配
├── src/
│   ├── main.cpp                      # OrderBook 本地演示程序
│   ├── gateway_main.cpp              # 单机多分片 WebSocket 网关服务端入口
│   └── raft_node_main.cpp            # NuRaft 共识节点 + WebSocket 网关入口 (ordermatch_raft_node)
├── scripts/
│   └── start_raft_cluster.sh         # 本机多节点 Raft 集群一键启动脚本
├── tests/
│   ├── test_order_book.cpp           # 核心撮合单元测试与 10 万次随机压力测试
│   ├── test_router_ws.cpp            # 多分片路由与双客户端 WebSocket 端到端集成测试
│   └── test_nuraft_cluster.cpp       # 3 节点 NuRaft 共识复制与主备切换集成测试
├── bench/
│   └── bench_order_book.cpp          # 100 万次混合操作吞吐量与延迟分位基准测试
├── web/
│   └── index.html                    # 单账户 WebSocket 前端测试控制台
└── third_party/                      # Git Submodules (NuRaft, asio)
```

---

## 构建与运行

### 环境要求
- 支持 **C++20** 的编译器（Clang 17+ / GCC 11+ / MSVC 19.30+）
- **CMake** >= 3.20

### 拉取子模块并编译（Release 模式）

```bash
git submodule update --init --recursive
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

### 运行全部测试（核心单测 + WebSocket 集成 + 3 节点 NuRaft 故障切换）

```bash
ctest --test-dir build --output-on-failure
```

### 一键启动 3 节点 NuRaft 共识集群

```bash
./scripts/start_raft_cluster.sh
```
- 默认启动 3 个节点（Raft 端口 `19101~19103`，WebSocket 端口 `8081~8083`），日志输出至 `logs/raft_node_<id>.log`，按 `Ctrl+C` 自动停止全部节点。
- 也可自定义节点数与起始端口：`./scripts/start_raft_cluster.sh 3 19301 8381`。
- 用浏览器打开两个标签页访问 `web/index.html`（如 `?account=10` 与 `?account=20`），连接状态为 `LEADER` 节点的 WebSocket 端口即可测试下单、改单、撤单与 Maker/Taker 实时成交通知。

### 启动单机版网关 / 本地演示 / 基准测试

```bash
./build/ordermatch_gateway 8080
./build/orderbook_demo
./build/orderbook_bench
```

基准测试参考（1,000,000 次随机限价/市价/撤单混合操作，AppleClang Release 模式）：
- **吞吐量**：`3.32 M ops/sec`
- **延迟分位**：`p50 = 153 ns` / `p95 = 478 ns` / `p99 = 759 ns`

---

## WebSocket JSON 协议示例

- **账户绑定**：
  ```json
  {"op":"auth","accountId":10}
  ```
- **下单**：
  ```json
  {"op":"submit","orderId":1001,"accountId":10,"symbol":"BTC-USDT","side":"sell","type":"limit","price":10000,"qty":10,"tif":"GTC"}
  ```
- **改单**：
  ```json
  {"op":"modify","orderId":1001,"accountId":10,"price":10000,"qty":5}
  ```
- **撤单**：
  ```json
  {"op":"cancel","orderId":1001,"accountId":10}
  ```
- **成交通知（分别推送给 Maker 与 Taker）**：
  ```json
  {"event":"trade","symbol":"BTC-USDT","sequence":2,"makerOrderId":1001,"takerOrderId":1002,"price":10000,"qty":4,"role":"maker"}
  ```
