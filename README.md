# Redis 连接池 (C++17)

 Redis 连接池。核心就一件事：业务线程从池子里借一条连接用完自动还回来，不用每次 `SET` 前都重新 `TCP connect + AUTH`。池子带按需扩容、空闲回收、PING 探活，线程安全，单例。

项目里还带了一个 `RedisDAO`（只做命令封装，不碰连接生命周期）和一个 `client.cpp` 压测程序：多线程用连接池 vs 多线程每次裸连。

---

## 环境与依赖

| 组件                  | 版本 / 说明                                                  |
| :-------------------- | :----------------------------------------------------------- |
| 系统                  | WSL2 Anolis 8 (CentOS 8 系)                                  |
| 编译器                | g++ 8.5.0，C++17，需要 `-pthread`                            |
| hiredis               | 1.6.0，源码编译安装到 `/usr/local`（`redisConnectWithTimeout` / `redisCommand`） |
| nlohmann/json         | 3.12.0，单头文件 `nlohmann/json.hpp`，已放在仓库 `nlohmann/` 下。来源：https://github.com/nlohmann/json/releases |
| Redis                 | 6.2.21，本地 `127.0.0.1:6379`                                |
| 调试/检查工具（可选） | ASan + UBSan、TSan、valgrind/helgrind、gdb、redis-cli        |

---

## 目录结构

```
RedisConnection/
├── client.cpp                    # 压测入口：testpool / testnopool
├── config/
│   └── redis_pool_json           # 连接池 + Redis 配置
├── include/
│   ├── RedisConnection.h         # 单条连接：建连、AUTH、PING、释放
│   ├── RedisConnectionPool.h     # 连接池单例
│   └── RedisDAO.h                # Redis 命令封装，借用连接不拥有连接
├── src/
│   ├── RedisConnection.cpp
│   ├── RedisConnectionPool.cpp
│   └── RedisDAO.cpp
├── nlohmann/
│   └── json.hpp
└── README.md
```

---

## 编译与运行

普通构建（`-O2`）：

```bash
g++ -std=c++17 -O2 -Wall -Wextra -pthread \
    -Iinclude -I. \
    client.cpp src/*.cpp \
    -L/usr/local/lib -lhiredis -Wl,-rpath,/usr/local/lib \
    -o client
```

带 ASan + UBSan 的调试构建：

```bash
g++ -std=c++17 -g -O0 -Wall -Wextra -pthread \
    -fsanitize=address,undefined \
    -Iinclude -I. \
    client.cpp src/*.cpp \
    -L/usr/local/lib -lhiredis -Wl,-rpath,/usr/local/lib \
    -o client_asan
```

TSan 构建（和 ASan 互斥，单独编）：

```bash
g++ -std=c++17 -g -O1 -pthread \
    -fsanitize=thread \
    -Iinclude -I. \
    client.cpp src/*.cpp \
    -L/usr/local/lib -lhiredis -Wl,-rpath,/usr/local/lib \
    -o client_tsan
```

运行：

```bash
./client
```

### 配置

`config/redis_pool_json`：

```json
{
  "pool":    { "initSize": 10, "maxSize": 20 },
  "inspect": { "inspectIntervalSec": 15, "maxIdleSec": 60, "pingTimeoutSec": 1 },
  "timeout": { "acquireTimeoutMs": 3000, "connectTimeoutMs": 1000 },
  "redis":   { "host": "127.0.0.1", "port": 6379, "passWd": "" }
}
```

| 字段                 | 含义                                                    |
| :------------------- | :------------------------------------------------------ |
| `initSize`           | 初始连接数，也是空闲回收的下限                          |
| `maxSize`            | 连接总数上限（空闲 + 借出）                             |
| `inspectIntervalSec` | 巡检线程的轮询间隔                                      |
| `maxIdleSec`         | 连接最长空闲时间，超过则回收                            |
| `pingTimeoutSec`     | 巡检 PING 的单次超时                                    |
| `acquireTimeoutMs`   | 借连接的等待超时，超时返回 `nullptr`                    |
| `connectTimeoutMs`   | 建连 / AUTH 超时                                        |
| `passWd`             | Redis 密码；留空表示服务端没配 `requirepass`，跳过 AUTH |


---

## 设计要点

- **单例**：`RedisConnectionPool::getInstance()`，`start(path)` 读配置、初始化删除器、建初始连接、拉起两个后台线程。
- **RAII 归还**：借出去的类型是 `std::unique_ptr<RedisConnection, 自定义删除器>`。业务线程拿到 `conPtr` 后无论正常走完还是提前 return，作用域结束都会触发删除器，在锁内把连接放回 `idleCons` 并 `notify_all`。业务代码不用手动“还连接”。
- **按需创建**：`createCon` 线程等条件 `!run || (curentSize < maxSize && idleCons.empty())`，只有池子空了且还没到上限才造新连接；建连（TCP + AUTH）在锁外做，造好再入队。
- **巡检**：`inspectCon` 线程每隔 `inspectIntervalSec` 醒一次：
  1. 从队首（时间戳最老）淘汰空闲超过 `maxIdleSec` 的连接，但不低于 `initSize`；
  2. 把剩下的一半空闲连接挪到 `checkCons`，**解锁后**逐条 PING；
  3. PING 通过的 `returnCon` 放回池子；某条失败就直接释放它，并把本轮剩下的全部还回去（策略：一条坏，剩下的也别探了）。
- **析构**：`run = false` → `notify_all` → `join` 两个后台线程 → 等业务线程归还（`curentSize == idleCons.size()`，有超时兜底）→ 释放空闲队列里所有连接。

```mermaid
stateDiagram-v2
    [*] --> IDLE: initConnection 成功
    IDLE --> BORROWED: acquireCon
    BORROWED --> IDLE: 作用域结束 删除器归还
    BORROWED --> DEAD: 连接已失效 m_ctx 为空
    IDLE --> CHECKING: 巡检移入 checkCons
    CHECKING --> IDLE: PING 成功
    CHECKING --> DEAD: PING 失败
    IDLE --> DEAD: 空闲超时回收
    DEAD --> [*]: freeConnection
```

```mermaid
sequenceDiagram
    participant B as 业务线程
    participant P as RedisConnectionPool
    participant Q as idleCons
    participant C as createCon 线程
    participant I as inspectCon 线程
    participant R as Redis

    B->>P: acquireCon()
    P->>Q: 加锁 wait_for 直到队列非空或停止
    Q-->>P: 取队首 unique_ptr 并 pop
    P-->>B: 返回 conPtr
    B->>R: RedisDAO 发命令
    Note over B,Q: 作用域结束, conPtr 析构触发删除器
    B->>Q: 加锁 returnCon 更新时间戳并 emplace
    B-->>C: notify_all
    C->>R: 队列空且未到上限时 在锁外建连加 AUTH
    C->>Q: 加锁入队 curentSize 加一
    C-->>B: notify_all
    I->>Q: 加锁回收超时空闲 挪一半到 checkCons
    I->>R: 解锁后逐条 PING
    I->>Q: 加锁 returnCon 或销毁坏连接
```

---

## 测试与压测结果

测试环境：WSL2 Anolis 8，Redis 6.2.21 本机 `127.0.0.1:6379`，48 线程 × 100 轮 × 每轮 8 条命令（`Set / Get / Set / ExistsKey` × 2）。

### 正确性

| 用例                                             | 结果                                                         |
| :----------------------------------------------- | :----------------------------------------------------------- |
| 48 线程 × 100 轮压测（ASan 构建）                | 连续 3 次 `ok=38400 fail=0`，正常析构退出                    |
| 错误密码启动                                     | `acquireCon()` 返回 `nullptr`，池里没有死连接                |
| 用 `redis-cli CLIENT KILL` 杀掉 2 条空闲连接     | 巡检 PING 发现并替换，之后借出的 8 条连接全部可用            |
| 空闲回收（`inspectIntervalSec=1, maxIdleSec=2`） | 空闲 5 秒后 Redis `CLIENT LIST` 连接数 11 → 7（回落到 `initSize` 附近） |
| 借连接超时 / Redis 停掉再重启                    | 超时返回 `nullptr`；重启后 creator 线程重试建连，池子恢复可用 |
| ASan + UBSan                                     | 无内存错误、无泄漏                                           |
| TSan（16 线程 × 30 轮、32 线程 × 50 轮）         | 零报告                                                       |
| helgrind                                         | 仅 2 条 “Possible data race”，都落在 `std::atomic_bool run` 上（helgrind 不识别 C++11 原子操作，误报），无其他竞争 |

### 性能

同一台机器、同一份代码、`-O2`，每轮“借一次连接做 8 条命令”，池子 vs 每次裸连，每组跑两次：

| 线程 × 轮次 | 命令总数 | 连接池 ops/s | 裸连 ops/s  | 提升        |
| :---------- | :------- | :----------- | :---------- | :---------- |
| 1 × 200     | 1600     | 2672 / 2830  | 2218 / 2439 | +16% ~ +20% |
| 8 × 100     | 6400     | 8524 / 8390  | 6889 / 6345 | +24% ~ +32% |
| 48 × 100    | 38400    | 9189 / 9070  | 7251 / 7020 | +27% ~ +29% |

结论和观察：

- 池子省掉的是每次借连接的 `TCP connect + AUTH`。这里一次借出要做 8 条命令，建连开销被摊薄，提升幅度有限（十几到三十个百分点），属于合理范围；如果一次借出只做一两条命令，差距会更明显。
- 并发上到 48 线程时吞吐只比 8 线程高一点（~9.2k vs ~8.5k ops/s），瓶颈在 Redis 单线程处理命令本身，加上池子的单锁 + `notify_all` 惊群。进一步优化方向是拆成两个条件变量后把 `notify_all` 换成 `notify_one`。
- WSL2 虚拟化环境 + 本机回环，数据有波动，上表是同一时段的两次测量。

---

## 踩过的坑与设计决策

这一节的结论都来自实际改动（也就是 Git 历史里的推进过程）。

### 1. 删除器统一“归还”，资源释放交给池子析构

一开始删除器里分了两条路：池子还在跑就归还，池子停了就 `delete`。后来统一成：删除器只负责“把连接还给池子”（锁内 `returnCon`），真正的释放统一放到池子析构里做。池子析构时用 `u_con.release()->freeConnection()` 拿回裸指针再主动释放，避免 `conPtr` 析构时又跑一遍删除器把连接塞回一个正在销毁的队列。

另外删除器里要判空：`con == nullptr` 直接返回；`con->m_ctx == nullptr` 说明是条死连接，不归还，直接 `freeConnection()`，也不能让 `curentSize` 对不上账。

### 2. `auto& con = idleCons.front()` 改成 `auto con = std::move(idleCons.front())`

`front()` 返回的是引用。原来的写法先拿引用再 `pop()`，元素被销毁后引用立刻悬空，后面 `con->...` 就是 UB——而且这种 bug 很阴：空壳 `unique_ptr` 析构时删除器拿到 `nullptr` 什么都不做，不报错不崩溃，只是偶发段错误或者读到脏数据。改成 `std::move` 在 `pop()` 之前把所有权摘走，队列里只剩一个空壳给 `pop()` 销毁。

同样的坑也出现在巡检线程的 `checkCons`（`vector<conPtr>`）：`std::move(checkCons[i])` 之后原位置留下空指针，遍历时必须 `if (!u_con) continue;`，并且每一轮结束要清空，否则下一轮拿到空壳去 `Ping()` 直接段错误。

### 3. 析构里用 `join()` 而不是 `detach()`

`detach()` 看着省事，但会让后台线程和池子析构赛跑：池子析构完 `mtx`、`cv`、`idleCons` 全销毁了，creator / inspector 线程可能刚好醒过来去读 `run`、抢锁，直接崩。所以析构里：`run = false` → `notify_all` → `join` 两个线程 → 等借出的连接归还 → 释放剩余连接。

配套的坑：`createCon` 的 `cv.wait` 谓词必须带上 `!run`，否则析构时 `notify_all` 叫醒它，它发现条件不满足又睡回去，`join` 永远等不到线程结束，死锁。

### 4. 按需扩容的几个条件

最早把 `curentSize` 初始化成 `initSize`，导致 creator 的 `curentSize < maxSize` 永远不成立，并发峰值卡在 4 上不去。修完又发现只判断总数不够：池子里明明有空闲连接也会继续造。最终条件：

```cpp
cv.wait(lock, [this]() { return !run || (curentSize < maxSize && idleCons.empty()); });
```

`curentSize++` 放在锁内入队之后（早期放锁外，出现过 `curentSize` 超过 `maxSize`、析构等待卡死）。建连本身（TCP + AUTH）挪到锁外，别拿着互斥锁做网络 IO。

### 5. 巡检线程：锁里不做 IO，归还别走删除器

- 先把要探活的一半挪进 `checkCons`，解锁后 PING，避免一次网络超时把整个池子卡住。
- PING 通过的连接是“池子自己挪出去的”，不是业务线程借的，不能用删除器归还（早期走删除器导致借出计数被多减，后面这些只用于测试的 `borrow/peek` 计数已经删掉了）。现在统一加锁调用 `returnCon`。
- `std::mutex` 不可重入，inspect 里已经在锁内的分支不能再套一层 `lock_guard`，否则自己把自己锁死。
- 早期 `if (!run) return;` 直接从循环里 return，会导致 `checkCons` 里的连接流落在外面，析构时等不到 `curentSize == idleCons.size()`。改成每轮无论什么分支都把 `checkCons` 里的连接处理干净。

### 6. 建连失败不入池

`initConnection` 返回 `bool`，`RedisConnection` 只默认构造不建连，真正的连接由 `initConnection` 建立。这样构造函数不吞错误，返回值有意义：`initCon` 失败就直接报错退出；`createCon` 失败就丢弃这条连接、`sleep_for(1s)` 退避后重试，不会把死连接塞进空闲队列，也不会失败时疯狂刷日志空转。

### 7. 调试层面的经验

- `std::cout` 不加 `endl` 在输出重定向时是块缓冲的，程序卡死时日志根本没刷出来，看起来像“这行没执行”；调试打印用 `std::endl` 或 `std::cerr` 立刻能看见。
- `gdb` 看多线程挂起：`catch throw` 抓异常构造点，`thread apply all bt` 看所有线程栈，定位是哪两个线程在互相等锁。
- 用 `redis-cli CLIENT LIST` 看连接数、`CLIENT KILL ID <id>` 主动弄坏一条服务端连接，可以在不重启 Redis 的情况下测 PING 探活的恢复路径。
- 内存问题先上 ASan + UBSan；并发问题用 TSan（和 ASan 不能同时开），TSan 报不出来再用 helgrind 交叉验证。

### 8. 已知限制 / 后续

- 消费者和 creator 共用一个条件变量，所以归还连接只能用 `notify_all`：换成 `notify_one` 有可能叫醒 creator，它一看条件不满足又睡回去，而该醒的消费者没醒，丢唤醒。想优化得先拆成两个条件变量。
- `createCon` 是“先建好一条再去 `wait`”，所以空闲时后台线程手里会一直多攥着一条没计入 `curentSize` 的活连接，Redis 上看起来会比预期多一条。
