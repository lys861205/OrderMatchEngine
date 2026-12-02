# OrderMatch

基于经典文章 **《How to Build a Fast Limit Order Book》** 原则实现的 **C++20 高性能交易撮合引擎**。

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
  - `Order`、`Limit` 与 `OrderBookEvent` 均采用 `alignas(64)` 缓存行对齐；价格与数量统一使用 `uint64_t` 定点数（Tick / Lot），避免浮点精度问题。
- **完整订单类型与生效时间（Time-In-Force）**：
  - **限价单（`Limit`）** & **市价单（`Market`）**（市价单绝不入簿，流动性耗尽时余量自动撤单）。
  - **`GTC`**（Good-Till-Cancel）、**`IOC`**（Immediate-Or-Cancel）、**`FOK`**（Fill-Or-Kill）、**`PostOnly`**（只做 Maker，若交叉则直接撤单）。
- **无锁事件输出（Lock-Free SPSC RingBuffer）**：
  - 通过 C++20 `concept` [`OrderBookListener`](include/orderbook/order_book.hpp) 实现零虚函数开销的事件回调，内置 [`SpscRingBuffer`](include/orderbook/ring_buffer.hpp) 与 [`RingBufferListener`](include/orderbook/ring_buffer.hpp) 支持异步下游消费（清结算 / 行情 / WAL / Kafka 桥接）。

---

## 项目结构

```text
OrderMatch/
├── CMakeLists.txt
├── README.md
├── include/orderbook/
│   ├── types.hpp          # 定点数类型、订单请求、成交/撤单/L2 快照事件定义
│   ├── object_pool.hpp    # 分块预分配对象池（O(1) 分配回收、指针稳定）
│   ├── order.hpp          # 64 字节对齐 Order 节点与 Limit 价格档位（侵入式双向链表）
│   ├── order_book.hpp     # OrderBook 核心撮合引擎与 OrderBookListener concept
│   └── ring_buffer.hpp    # 无锁 SPSC RingBuffer 与 RingBufferListener
├── src/
│   └── main.cpp           # 演示程序（挂单、撮合、撤单、市价扫盘、L2 盘口输出）
├── tests/
│   └── test_order_book.cpp # 单元测试与 10 万次随机压力测试、双线程 RingBuffer 测试
└── bench/
    └── bench_order_book.cpp # 100 万次混合操作吞吐量与延迟分位基准测试
```

---

## 构建与运行

### 环境要求
- 支持 **C++20** 的编译器（Clang 17+ / GCC 11+ / MSVC 19.30+）
- **CMake** >= 3.20

### 编译（Release 模式）

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

### 运行单元测试

```bash
ctest --test-dir build --output-on-failure
```

### 运行演示程序

```bash
./build/orderbook_demo
```

### 运行性能基准测试

```bash
./build/orderbook_bench
```

基准测试输出示例（1,000,000 次随机限价/市价/撤单混合操作，AppleClang Release 模式）：
- **吞吐量**：`3.32 M ops/sec`
- **延迟分位**：`p50 = 153 ns` / `p95 = 478 ns` / `p99 = 759 ns`

---

## 快速使用示例

```cpp
#include "orderbook/order_book.hpp"

using namespace orderbook;

int main() {
    OrderBook book;
    BufferedEventListener listener;

    // 挂入限价卖单：orderId=1, accountId=100, 卖 20 份 @ 10100
    book.submitOrder({1, 100, Side::Sell, OrderType::Limit, 10100, 20}, listener);

    // 提交 Post-Only 买单（若会立即成交则自动拒绝）
    book.submitOrder({2, 101, Side::Buy, OrderType::Limit, 10050, 10, TimeInForce::PostOnly}, listener);

    // 提交市价买单扫盘
    book.submitOrder({3, 102, Side::Buy, OrderType::Market, 0, 15}, listener);

    // O(1) 撤单
    book.cancelOrder(2, listener);
    return 0;
}
```
