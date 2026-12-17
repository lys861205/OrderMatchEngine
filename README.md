# OrderMatch

面向低延迟量化交易与撮合仿真场景实现的 **C++20 零热路径堆分配限价订单簿（Limit Order Book）、多分片无锁路由定序层与 NuRaft 高可用共识集群**。

---

## 核心特性

- **严格价格时间优先（Price-Time Priority）**：
  - 买盘（Bids）按价格从高到低、卖盘（Asks）按价格从低到高排序，同一价格档位内严格按照先进先出（FIFO）顺序撮合。
- **三层全零堆分配复合数据结构（True Zero Hot-Path Heap Allocation）**：
  - **价格优先层（[`PriceSideLadder`](include/orderbook/price_ladder.hpp)）**：采用 **65,536 Tick 平坦直接寻址数组**（`O(1)` 零哈希定位已有档位）+ **常驻 L1 Cache（~8.1 KB）的三级 64 位分层位图**（利用 `std::countr_zero` / `std::countl_zero` 硬件位扫描指令 `O(1)` 定位相邻非空价格档位）+ **`Limit` 侵入式有序双向链表**（单次指针解引用访问 BBO 与扫盘切换）+ 超界离群价格 [`FlatHashMap`](include/orderbook/flat_hash_map.hpp) 兜底。原生支持股票/期货**涨跌停板与最小变动价位配置（[`PriceLadderConfig`](include/common/types.hpp)）**及首单自动居中锚定。
  - **时间队列层（[`Order`](include/orderbook/order.hpp) & [`Limit`](include/orderbook/order.hpp)）**：每个价格档位内部采用侵入式双向链表，结合分块预分配对象池 [`ObjectPool`](include/orderbook/object_pool.hpp) 实现 `O(1)` 节点分配回收与指针稳定。
  - **订单索引层（[`FlatHashMap`](include/orderbook/flat_hash_map.hpp)）**：自研预分配**开放寻址平坦哈希表**（16B 紧凑 KV 槽位、单条 64B 缓存行容纳 4 槽、线性探测 + **Knuth Algorithm R 后移填坑删除实现永久零墓碑**），结合 `findSlot` / `eraseAt` 单次探测删除实现严格 **`O(1)` 零分配撤单**。
- **极致单缓存行压缩（64-Byte Single Cache Line Packing）& 定点数化**：
  - 消除 `Order` 与所属 `Limit` 的冗余价格存储，将 [`Order`](include/orderbook/order.hpp) 与 [`Limit`](include/orderbook/order.hpp) 均严格压缩至 **64 字节单条 CPU 缓存行**（`static_assert(sizeof(Order) == 64 && sizeof(Limit) == 64)`）；价格与数量全程采用 `uint64_t` 定点数（Tick / Lot）。
- **物理内存锁定、2MB 大页（HugePages）与启动预热（[`memory_prefault.hpp`](include/common/memory_prefault.hpp)）**：
  - 核心容器（[`ObjectPool`](include/orderbook/object_pool.hpp)、[`FlatHashMap`](include/orderbook/flat_hash_map.hpp)、[`PriceSideLadder`](include/orderbook/price_ladder.hpp)、[`SpscRingBuffer`](include/common/ring_buffer.hpp)）统一底层接入 [`PrefaultedBuffer<T>`](include/common/memory_prefault.hpp)：支持三级自适应内存承载（`>= 2 MB` 优先显式静态 2MB 大页 `MAP_HUGETLB` / 透明大页 `MADV_HUGEPAGE` -> `>= 64 KB` 页对齐匿名 `mmap` -> 64B 对齐堆兜底），大幅降低随机跳址下的 **TLB Miss**。
  - 启动期强制写遍历所有物理页帧（Pre-faulting）并执行进程级 `mlockall` 与缓冲区级 `mlock` / `VirtualLock` 物理锁页，结合交易对预建簿（`preallocateSymbol`）与绑核后本地 `dTLB` 预热（`warmMemory` / `warmTlb`），彻底消除盘中缺页中断（CoW Page Fault）、Swap 换页及首单冷启动延迟毛刺。
- **机构级交易语义、自成交防范（STP）与账户鉴权**：
  - **限价单（`Limit`）** & **市价单（`Market`）**（市价单绝不入簿，流动性耗尽时余量自动撤单）。
  - **`GTC`**、**`IOC`**、**`FOK`**、**`PostOnly`**（只做 Maker，交叉则直接撤单）。
  - **自成交防范（[`StpMode`](include/common/types.hpp)）**：完整支持 `CancelResting`（撤静止挂单）、`CancelAggressor`（撤主动吃单）、`CancelBoth`（双撤）三种主流交易所模式，并保证 `FOK + STP` 下自有流动性剔除的原子性。
  - **三分支 `modifyOrder`**：支持同价缩量（`O(1)` 原地修改，**保留队列位置**）、同价增量（`O(1)` 移至同档位队尾，失去原队位）与改价；针对 `PostOnly` 挂单改价穿盘实行**原子拒单并完整保留原挂单队列位置**。
  - **账户归属鉴权与明确拒单回报（`OrderRejectedEvent`）**：严格校验撤单/改单 `accountId` 归属权、Tick 步长与涨跌停价格带，失败时实时推送有序 `rejected` 事件。
- **无锁 SPSC RingBuffer、CPU 绑核与多分片路由定序层**：
  - [`RouterSequencer`](include/router/router_sequencer.hpp) 按 `Symbol` 路由到多个支持 CPU 核心亲和性绑定（[`cpu_affinity.hpp`](include/common/cpu_affinity.hpp)）的 [`MatchingShard`](include/router/matching_shard.hpp)，通过缓存行隔离的 [`SpscRingBuffer`](include/common/ring_buffer.hpp) 无锁投递与终态路由自动清理。
- **NuRaft 共识集群（高可用热备 & 自动选主）**：
  - 集成 eBay **NuRaft** + 独立 **Asio**（以 Git Submodule 管理于 `third_party/`），通过 [`OrderBookStateMachine`](include/consensus/orderbook_state_machine.hpp) 实现 Leader 对外吐事件、Follower 静默同步热备盘口、Leader 宕机后亚秒级自动选主接管。
- **高性能 WebSocket 网关（uWebSockets + nlohmann/json）& 测试控制台**：
  - [`WsGatewayT`](include/router/ws_gateway.hpp) 基于 **uWebSockets**（`uSockets` `kqueue`/`epoll` 事件循环）与 **nlohmann/json**（[`json_codec.hpp`](include/router/json_codec.hpp)）实现低延迟 WebSocket 服务端，精准将成交、状态与拒单事件推送给对应的 Maker 和 Taker 客户端，并提供浏览器测试台 [`web/index.html`](web/index.html)。

---

## 项目结构

```text
OrderMatch/
├── CMakeLists.txt
├── .gitmodules
├── README.md
├── include/
│   ├── common/                       # 公共基础定义（撮合、路由、共识共用）
│   │   ├── cpu_affinity.hpp          # 跨平台线程 CPU 核心亲和性绑定 (Linux/macOS/Windows)
│   │   ├── memory_prefault.hpp       # 2MB 大页 (HugePages)、物理页预热 (Pre-faulting) 与 mlock 锁页缓冲区
│   │   ├── ring_buffer.hpp           # 无锁 SPSC RingBuffer 模板（大页预热 + Acquire-Release + 缓存索引）
│   │   └── types.hpp                 # 定点数类型、STP/TIF/拒单枚举、涨跌停配置与事件结构体
│   ├── orderbook/                    # 撮合引擎核心模块（100% 零热路径堆分配）
│   │   ├── flat_hash_map.hpp         # 预分配开放寻址平坦哈希表（线性探测 + 后移删除零墓碑）
│   │   ├── object_pool.hpp           # 分块预分配对象池（O(1) 分配回收、指针稳定）
│   │   ├── order.hpp                 # 严格 64B 单缓存行 Order 节点与 Limit 侵入式双链表档位
│   │   ├── order_book.hpp            # OrderBook 核心撮合引擎与 OrderBookListener concept
│   │   ├── price_ladder.hpp          # 64K Tick 平坦价格阶梯 + 三级 64 位分层位图 + 离群兜底
│   │   ├── ring_buffer.hpp           # 64B 对齐 OrderBookEvent & RingBufferListener
│   │   └── types.hpp                 # 兼容转发至 common/types.hpp
│   ├── router/                       # 独立路由定序与 WebSocket 网关模块
│   │   ├── json_codec.hpp            # 基于 nlohmann/json 的请求解析 & 事件序列化
│   │   ├── matching_shard.hpp        # 单线程撮合分片（托管多 Symbol OrderBook）
│   │   ├── router_sequencer.hpp      # 按 Symbol 路由 + 单调 SequenceId 定序 + 终态路由清理
│   │   └── ws_gateway.hpp            # 基于 uWebSockets 的高性能 WebSocket 服务端模板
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
│   ├── test_order_book.cpp           # 核心撮合、FlatHashMap、三级位图边界、STP、鉴权与压测
│   ├── test_router_ws.cpp            # 多分片路由、越权拒单与双客户端 WebSocket 端到端集成测试
│   └── test_nuraft_cluster.cpp       # 3 节点 NuRaft 共识复制与主备切换集成测试
├── bench/
│   └── bench_order_book.cpp          # 100 万次混合操作纯引擎吞吐量与逐笔延迟分位基准测试
├── web/
│   └── index.html                    # 单账户 WebSocket 前端测试控制台
└── third_party/                      # Git Submodules (NuRaft, asio, json, uWebSockets)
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

### 启动单机版网关 / 本地演示 / 基准测试

```bash
./build/ordermatch_gateway 8080
./build/orderbook_demo
./build/orderbook_bench
```

### 一键启动 3 节点 NuRaft 共识集群

```bash
./scripts/start_raft_cluster.sh
```
- 默认启动 3 个节点（Raft 端口 `19101~19103`，WebSocket 端口 `8081~8083`），日志输出至 `logs/raft_node_<id>.log`，按 `Ctrl+C` 自动停止全部节点。
- 也可自定义节点数与起始端口：`./scripts/start_raft_cluster.sh 3 19301 8381`。

### Linux 生产环境大页（HugePages）与物理锁页配置（可选）

`PrefaultedBuffer` 在未配置静态大页的开发机/容器上会自动无感回退至透明大页（THP）或普通页预热；在 Linux 生产宿主机上配置以下参数即可激活显式 **2MB `MAP_HUGETLB` 静态大页**与 **100% 物理内存锁定**：

```bash
# 预留 1024 个 2MB 静态大页（共 2GB）
sudo sysctl -w vm.nr_hugepages=1024

# 解除进程 mlock 锁定内存上限（或在 systemd 中配置 LimitMEMLOCK=infinity）
ulimit -l unlimited
```

---

## 性能基准测试（1,000,000 次随机限价/市价/撤单混合操作，AppleClang `-O3`）

| 指标 | 实测结果 |
| :--- | :---: |
| **纯引擎吞吐量（无逐笔计时器开销）** | **`11.03 M ops/sec`（平均 `90.65 ns/op`）** |
| **带逐笔计时总吞吐量** | **`3.55 M ops/sec`（`0.28 s`）** |
| **p50 延迟** | **`157 ns`** |
| **p95 延迟** | **`309 ns`** |
| **p99 延迟** | **`463 ns`** |

---

## WebSocket JSON 协议示例

- **账户绑定**：
  ```json
  {"op":"auth","accountId":10}
  ```
- **下单（可选 `stp`: `"none"` / `"cancel_resting"` / `"cancel_aggressor"` / `"cancel_both"`）**：
  ```json
  {"op":"submit","orderId":1001,"accountId":10,"symbol":"BTC-USDT","side":"sell","type":"limit","price":10000,"qty":10,"tif":"GTC","stp":"cancel_resting"}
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
- **拒单通知（越权撤改 / 单号不存在 / `PostOnly` 改价穿盘 / 非法价格步长）**：
  ```json
  {"event":"rejected","symbol":"BTC-USDT","sequence":3,"orderId":1001,"op":1,"reason":6}
  ```
