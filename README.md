# KVStore

KVStore 是一个使用 C11 编写的类 Redis 键值存储项目。

项目包含 KV 服务端、基于 eBPF 的同步辅助程序，以及内存压力、持久化和主从同步测试工具。

## 功能特点


| 模块          | 主要内容                                                          |
| ------------- | ----------------------------------------------------------------- |
| 基础操作      | 键值写入、读取、删除、存在性判断及键数量查询                      |
| 存储引擎      | 可通过配置选择红黑树、哈希表或跳表                                |
| 网络通信      | 基于 epoll 的 Reactor 模型，使用 RESP 编码请求和响应              |
| 快照持久化    | 通过子进程生成快照，启动时加载快照数据                            |
| AOF 模块      | 日志队列、异步写入和 AOF 管理命令，使用 liburing                  |
| 主从同步      | RDB 快照通过 RDMA 全量传输，切换期间缓存写操作，随后进行实时同步  |
| eBPF 辅助同步 | 使用 uprobe 捕获修改操作，通过 BPF ring buffer 将事件交给同步程序 |
| 内存管理      | 内存池及可选的 jemalloc 接入                                      |

红黑树、哈希表和跳表是底层存储引擎的选择，对外提供统一的 KV 命令接口。

## 快速开始

### 环境与依赖

- Linux：运行时使用 epoll、eBPF、bpffs。服务启动需要可用的 RDMA 设备（可使用软件 RDMA）。
- Clang：项目采用 C11，以下示例使用 Clang 构建。
- CMake 3.16 或更新版本。
- 开发库：liburing、libbpf、libelf、zlib、libibverbs、librdmacm，以及 POSIX 线程支持。
- `redis-cli`：用于下面的基本命令示例。

同步程序使用 libbpf 的 `bpf_program__attach_uprobe_multi` 接口，运行环境需要支持 multi-uprobe 和 BPF ring buffer。服务端启动时会自动启动同步程序，因此单实例运行也需要准备 BPF 环境。主从同步的 RDB 全量传输还需要主、从两端都准备 RDMA 设备。

Ubuntu环境可以通过以下命令安装构建依赖和示例客户端。

```bash
sudo apt update
sudo apt install build-essential clang cmake liburing-dev libbpf-dev libelf-dev \
  libibverbs-dev librdmacm-dev rdma-core ibverbs-providers ibverbs-utils redis-tools
```

### 编译

服务端链接本地 NtyCo。默认使用同级目录 `../NtyCo` 中已编译的
`libntyco.a` 和配套的 `core/` 源码。

```bash
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_C_COMPILER=clang \
  -DCMAKE_CXX_COMPILER=clang++
cmake --build build -j
```

生成的可执行文件位于：

```text
bin/debug/
├── kvstore_server   # KV 服务端
├── kvstore_sync     # 同步辅助程序，由服务端自动启动
└── test_tool        # 测试工具
```

`kvstore_server` 和 `kvstore_sync` 需要放在同一目录。若使用 `Release` 构建，输出目录为 `bin/release/`。

编译完成后，按下一节挂载 bpffs 并运行权限配置脚本。重新编译 `kvstore_sync` 后需要再次运行该脚本。

### 准备运行环境

以下示例以普通用户启动服务端及其同步子进程。

先检查 bpffs 是否已挂载：

```bash
findmnt -t bpf /sys/fs/bpf
```

如果没有挂载，执行：

```bash
sudo mount -t bpf bpf /sys/fs/bpf
```

挂载后，在项目根目录以将要运行服务的普通用户执行：

```bash
./setup_bpf_permissions.sh
```

脚本检查 `bin/debug/kvstore_sync` 和 `bin/release/kvstore_sync`，为存在的版本设置 `cap_bpf,cap_perfmon,cap_sys_ptrace`；两个版本都存在时会同时设置。它还会创建 `/sys/fs/bpf/kvstore`，将 `/sys/fs/bpf` 设为 `711`，并将 `kvstore` 目录交给当前用户。所需的提权操作由脚本调用 `sudo` 完成。

### 准备 RDMA 设备

每个服务实例启动时都要能打开 RDMA CM 通道，并找到至少一个可访问的 ACTIVE 端口；检查失败会记录原因并退出。如果使用普通以太网卡，可创建 Soft-iWARP（`siw`）软件 RDMA 设备。以接口名为 `ens17` 的机器为例：

```bash
ip addr
sudo modprobe siw
sudo rdma link add siw0 type siw netdev ens17
ibv_devinfo
```

将 `ens17` 换成该机器实际用于主从通信、已配置 IP 的网卡名；两端的网卡名可以不同。

主库的 RDMA 监听端口在每次全量同步时由系统动态分配；跨主机部署时，从库除了能访问主库的 KV 端口，还必须能访问该临时端口。

### 创建配置并启动

在项目根目录执行以下命令，创建独立的运行目录和服务端配置：

```bash
mkdir -p run/single
cat > run/single/server.conf <<'EOF'
startPort = 8000
portCount = 1
netMode = 0
structure = 0
aof = 0
consoleOutput = 0
allocatorMode = 0
kvdb = autordb
EOF

cd run/single
../../bin/debug/kvstore_server server.conf
```

该配置使用红黑树存储，在 `8000` 端口提供服务，并在启动时查找当前运行目录下最新的快照文件。首次运行时没有快照，会从空数据库开始。

快照和 AOF 文件写入进程的当前工作目录。多个实例应使用不同的运行目录和监听端口。

主服务和同步辅助程序的诊断日志默认分别写入
`/tmp/kvstore-logs/kvstore_server_<端口>_<YYYY-MM-DD_HH-MM-SS>.log` 和
`/tmp/kvstore-logs/kvstore_sync_<端口>_<YYYY-MM-DD_HH-MM-SS>.log`。可在启动前设置
`KVSTORE_LOG_DIR` 指定日志目录。默认记录同步阶段、连接和异常摘要，
不逐条记录业务 SET/DEL。

`consoleOutput` 只控制 LOG 的终端输出：默认 `0` 不显示运行日志，`1` 将
DEBUG、INFO、WARN、ERROR、FATAL 全部同时输出到终端 stderr。
两种配置下日志文件均记录 INFO 及以上级别，libbpf 的诊断信息也经过同一日志入口。

数据加载、同步进程和监听端口初始化成功后显示 `Welcome`，关闭时显示 `Goodbye`。初始化失败时不会显示 `Welcome`。
`Goodbye` 在正常退出及收到 `SIGINT`/`SIGTERM` 时输出。

### 执行基本命令

保持服务端运行，在另一个终端依次执行：

```bash
redis-cli -h 127.0.0.1 -p 8000 SET hello world
# OK

redis-cli -h 127.0.0.1 -p 8000 GET hello
# "world"

redis-cli -h 127.0.0.1 -p 8000 EXIST hello
# (integer) 1

redis-cli -h 127.0.0.1 -p 8000 DEL hello
# (integer) 1
```

上面的返回值对应首次写入该键并依次执行的情况。示例使用项目定义的 `EXIST` 命令。

通过以下命令关闭服务端；关闭流程会触发快照保存：

```bash
redis-cli -h 127.0.0.1 -p 8000 SHUTDOWN
```

## 命令与配置

### 常用命令


| 命令        | 用法                | 说明                                      |
| ----------- | ------------------- | ----------------------------------------- |
| `SET`       | `SET key value`     | 写入键值，成功返回`OK`                    |
| `GET`       | `GET key`           | 读取值；未找到时返回字符串`-1`            |
| `DEL`       | `DEL key`           | 删除键，成功返回`1`，失败返回 `0`         |
| `EXIST`     | `EXIST key`         | 判断键是否存在，存在返回`1`，否则返回 `0` |
| `DBSIZE`    | `DBSIZE`            | 返回当前键数量                            |
| `FLUSHALL`  | `FLUSHALL`          | 清空当前实例的数据                        |
| `BGSAVE`    | `BGSAVE`            | 触发后台快照保存                          |
| `SHUTDOWN`  | `SHUTDOWN`          | 触发快照保存并关闭服务端                  |
| `RUNAOF`    | `RUNAOF`            | 启动 AOF 模块                             |
| `CLOSEAOF`  | `CLOSEAOF`          | 关闭 AOF 模块                             |
| `AOFSTATUS` | `AOFSTATUS`         | 查询 AOF 状态，返回`Running` 或 `Closed`  |
| `REPLICAOF` | `REPLICAOF ip port` | 连接指定主机并切换为从机                  |
| `REPLICAOF` | `REPLICAOF NO ONE`  | 解除主从关系并切换为主机                  |

命令定义见 command.h，执行逻辑见 kvstore.c。

### 服务端配置

服务端接收一个配置文件路径参数，文件使用 `key = value` 格式，不需要 INI 分节。


| 配置项          | 默认值 | 含义                                                                            |
| --------------- | ------ | ------------------------------------------------------------------------------- |
| `startPort`     | `8000` | 起始监听端口                                                                    |
| `portCount`     | `10`   | 连续监听的端口数量；                                                            |
| `netMode`       | `0`    | 启动时选择网络模型，`0` 使用 Reactor，`2` 使用单线程 NtyCo 协程                 |
| `structure`     | `0`    | 存储引擎：`0` 红黑树、`1` 哈希表、`2` 跳表                                      |
| `aof`           | `0`    | AOF 开关：`0` 关闭、`1` 开启                                                    |
| `consoleOutput` | `0`    | LOG 终端显示：`1` 显示全部级别、`0` 不显示；两者均记录 INFO 及以上到文件        |
| `allocatorMode` | `0`    | `0` 使用 malloc/free（可由 `LD_PRELOAD` 接入 jemalloc）；`1` 使用项目内部内存池 |
| `kvdb`          | 未设置 | 启动时加载的数据文件，未设置时不加载                                            |

内部内存池仅接管项目通过 `kvs_malloc/kvs_free` 发起的分配；直接调用 `malloc/free` 的代码仍走启动环境中的分配器。内部池处理不超过 8192 字节的分配，更大的分配回退到 `malloc/free`。内部池按尺寸档位分别加锁，支持跨线程分配和释放；销毁内存池前仍须停止所有使用它的线程。如需 jemalloc，配置 `allocatorMode = 0`，并在启动前设置 `LD_PRELOAD`，例如：

```bash
LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so ../../bin/debug/kvstore_server server.conf
```

请按目标机器实际安装路径调整库名；若未安装或路径错误，动态链接器可能忽略预加载。`allocatorMode` 不会修改或清除 `LD_PRELOAD`。同步辅助程序会继承该环境变量，但如果给 `kvstore_sync` 设置了文件能力，动态链接器可能忽略它。

启动参数会显示 `mallocBackend:jemalloc` 或 `mallocBackend:system malloc`，表示当前进程的 `malloc/free` 入口实际使用的分配器。`allocatorMode = 1` 时，`kvs_malloc/kvs_free` 的小块仍由内部内存池管理。

`kvdb` 的自动模式在服务进程的当前工作目录中查找文件，以文件名开头的十进制时间戳比较新旧。

- `autordb` 加载最新的 `.rdb.kv`。
- `autoaof` 加载最新的 `.aof.kv`。
- `auto` 在两种格式中加载最新的文件。时间戳相同时加载 AOF。
- 指定文件名时，按扩展名加载该 RDB 或 AOF。
- 省略 `kvdb`、将值留空或自动模式找不到匹配文件时，从空库启动。

快照文件使用项目自身的序列化格式。

### 主从同步示例

分别在两台已准备 RDMA 设备的机器上启动实例，使用相同的存储引擎配置，将主库和从库的监听端口设为 `8000` 和 `8500`，并把 `portCount` 都设为 `1`。下面以主库 `192.168.1.10`、从库 `192.168.1.11` 为例；请替换为两台机器用于 RDMA 通信的实际 IP。

两个实例启动后，在另一个终端将 `8500` 实例连接到主机：

```bash
redis-cli -h 192.168.1.11 -p 8500 REPLICAOF 192.168.1.10 8000
redis-cli -h 192.168.1.10 -p 8000 SET sync-demo hello
redis-cli -h 192.168.1.11 -p 8500 GET sync-demo
```

主从同步由三个阶段组成：主库生成 RDB 快照并经 RDMA 传给从库；快照传输期间的缓存写操作通过原有连接补齐；建立主从关系后由 eBPF 辅助实时同步。从机读取需要等待同步完成。

解除主从关系：

```bash
redis-cli -h 192.168.1.11 -p 8500 REPLICAOF NO ONE
```

## 项目结构与架构

```text
KVStore/
├── CMakeLists.txt          # 根构建配置
├── server_app/
│   ├── include/            # 服务端头文件
│   └── src/
│       ├── kvstore.c       # 启动入口、命令执行及存储引擎调度
│       ├── reactor.c       # epoll 网络事件处理
│       ├── dispatcher.c    # 请求缓存、RESP 请求转命令
│       ├── resp.c          # RESP 编解码
│       ├── kvRbTree.c      # 红黑树存储引擎
│       ├── kvHash.c        # 哈希表存储引擎
│       ├── kvSkiplist.c    # 跳表存储引擎
│       ├── serialize.c     # 快照序列化与反序列化
│       ├── rdma.c          # RDB 全量同步的 RDMA 连接与数据传输
│       ├── aof.c           # AOF 日志队列和异步写入
│       └── memPool.c       # 内存池
├── sync_app/
│   ├── include/            # 同步协议、BPF skeleton 等头文件
│   └── src/
│       ├── syncPro.c       # 同步进程入口
│       ├── syncPro.bpf.c   # eBPF 修改操作捕获程序
│       ├── hookCmd.c       # BPF 加载、uprobe 挂载及事件读取
│       ├── sync.c          # 同步事件处理与数据发送
│       └── syncQueue.c     # 同步队列
├── test_tool/              # 内存、持久化及主从同步测试
└── test.ini                # 测试工具配置
```

基本请求处理流程：

```text
客户端
  → TCP 连接 / epoll 事件
  → 请求缓存与 RESP 解析
  → 命令分发与执行
  → 红黑树 / 哈希表 / 跳表
  → RESP 响应
  → 客户端
```

主从同步期间，服务端通过 `librdmacm` 和 `libibverbs` 建立 RDMA 连接并传输 RDB 快照，随后通过原有连接发送切换期间缓存的操作；同步辅助进程通过 eBPF 获取修改事件，并参与后续实时同步。服务端与同步辅助进程通过 Unix Domain Socket 和 BPF map 交换数据或状态。

## 测试

测试工具通过 [test.ini](test.ini) 选择测试模式。从项目根目录执行：

```bash
./bin/debug/test_tool test.ini
```

运行前需要启动对应的服务端实例，并根据实际地址修改测试配置。仓库中的 `test.ini` 当前使用 `mode = 3`，即主从同步测试。


| `[common]` 中的 `mode` | 测试内容                                         | 对应配置节 |
| ---------------------- | ------------------------------------------------ | ---------- |
| `1`                    | 初始数据填充及混合`SET` / `GET` / `DEL` 压力测试 | `[memory]` |
| `2`                    | 写入数据、关闭服务端、重启后读取持久化数据       | `[store]`  |
| `3`                    | 全量同步、切换期间增量同步及实时同步验证         | `[sync]`   |

测试会写入或删除数据，主从同步测试会执行 `FLUSHALL`，请使用独立测试实例。

三种测试共用数据池，随机 Value 范围在 `[common]` 中统一配置（单位为字节，包含上下限）：

```ini
[common]
mode = 1
valueMinSize = 1
valueMaxSize = 10240
batchSize = 100
```

两项必须是正整数且 `valueMinSize <= valueMaxSize`；不填时分别默认 1、10240。设为相同值可测试固定长度，例如均为 4096 即所有 Value 为 4 KiB。接收缓冲与回复核验会随上限调整。数据池预分配约 `1000 × valueMaxSize` 字节，设置较大范围时需考虑客户端内存。每次运行由入口统一创建一份数据池，所选测试引用同一份池，退出时统一释放。默认使用准备数据池时的纳秒时间戳作为种子。要让多轮压测或不同模式使用相同样本，在 `[common]` 设置相同的正整数 `valueSeed`（例如 42），并保持 Value 范围一致。

三种测试的 SET、GET、DEL 都通过同一接口批量发送并逐条核验回复。`[common] batchSize` 控制每个连接每批最多发送的命令数，取值 1～1024，设为 1 时逐条收发。省略时沿用旧配置中的 `[memory] batchSize`，两处都省略时默认 10。

### 内存压力测试

将 `test.ini` 的 `[common]` 中的 `mode` 设为 `1`，并配置：

```ini
[memory]
ip = 127.0.0.1
port = 8000
startCount = 1000000
requestCount = 500000
```

测试工具在计时前生成 1000 个长度落在 `[valueMinSize, valueMaxSize]` 范围内的 Value 和所需 key，并准备完整操作序列、RESP 协议头和收发缓冲。执行时通过 `sendmsg` 引用共享 Value 池，交替发送和接收，直接在接收缓冲上核验回复，避免重复生成数据、编码协议和复制 Value。在 `[准备测试数据]` 和 `[开始测试]` 之间打印预填充和混合请求中所有计划 SET 的平均 Value 大小。预处理不计入阶段耗时。然后依次预填充 `startCount` 条数据、执行 `requestCount` 条混合请求，最后删除本次写入且尚未删除的 key。混合请求每五条按 `3 SET + 1 GET + 1 DEL` 组织。报告分别显示预填充、混合请求和清理阶段的命令数、耗时与 QPS。

### 持久化测试

将 `mode` 设为 `2`，并配置：

```ini
[store]
ip = 127.0.0.1
port = 8000
count = 100000
```

持久化测试使用公共 Key/Value 池，提前准备写入与逆序读取操作序列，并输出相同的预处理提示；重启后使用同一份池逐字节核验。

1. 在独立测试实例的服务端配置中选择持久化及重启加载方式。测试工具不切换 RDB/AOF 模式。
2. 运行测试工具；工具写入 `count` 条数据后发送 `SHUTDOWN`。
3. 服务端退出后，在原运行目录重启，使其加载刚保存的数据。
4. 回到测试工具终端按回车，逐项核验重启后的 Value 是否与写入时相同。

报告分别显示写入和核验阶段的命令数、耗时、QPS，以及首条数据不一致的 key 与实际回复。

### 主从同步测试

将 `mode` 设为 `3`。下面以两台已准备 RDMA 设备的机器为例，主、从机 IP 请按实际网络修改：

```ini
[sync]
masterIp = 192.168.1.10
masterPort = 8000
slaves = 192.168.1.11:8500
fullCount = 50000
incrCount = 30000
steadyCount = 30000
```

先在独立运行目录启动配置中对应的主、从实例，配置相同的存储引擎，并将 `portCount` 设为 `1`。测试工具会自动触发从机执行 `REPLICAOF`，无需提前建立主从关系。

主从同步的全量数据、循环写入、覆盖前的旧值以及阶段结束标记均引用公共池中的 Value；不再单独生成字符串或通过宏指定大 Value 比例。`FULL_`、`SWITCH_`、`LIVE_` 前缀的 Key 在预处理阶段生成，覆盖后的最终值随循环轮次从池中选择，核验使用相同映射。要测试大 Value，直接调整 `[common]` 的范围。

也可以在 `slaves` 中配置多个 `IP:端口`，测试多台从机。`fullCount` 控制全量数据规模，`incrCount` 是切换期间循环写入使用的普通 key 池大小，实际写入次数取决于切换阶段持续时间；`steadyCount` 控制主从关系建立后的业务操作数。

仓库中的 `test.ini` 可能包含当前开发环境的地址，运行前请将 `masterIp` 和 `slaves` 改为用于 RDMA 通信的实际 IP。使用绑定到物理网卡的软件 RDMA 设备时，不要将对端地址写成 `127.0.0.1`。

测试前先对主机和全部从机执行 `REPLICAOF NO ONE`，解除可能残留的复制关系，再逐台执行 `FLUSHALL` 并确认 `DBSIZE = 0`，然后填充数据并建立主从关系。成功、失败和收到 Ctrl+C/SIGTERM 均走同一结束恢复路径：停止写入并结束切换线程，解除所有节点的复制关系，清空主从数据，最后用新连接复查各节点 `DBSIZE = 0`。每项恢复操作最多重试三次，某节点失败仍继续处理其他节点。

报告显示 `环境恢复：成功/失败`；失败时指出具体节点、解除复制/清空/复查中的失败步骤和实际响应。这里恢复的是“所有节点独立运行且为空库”的测试基线，不备份或恢复测试前的业务数据。节点退出或无法连接时会报告恢复失败。

### 存储引擎与内存方案对比

红黑树、哈希表、跳表分别使用系统 malloc、项目新版内存池和 jemalloc，每个组合运行 5 次，共 45 次。

固定使用 Reactor、关闭 AOF，每轮启动独立空库实例，轮换引擎和内存方案的执行顺序。内存压力用例预填充 100,000 条、执行 100,000 条混合请求并清理 140,000 条，Value 为 1～2,048 字节，每批命令数为 20。混合QPS，包含预填充SET QPS与SET\GET\DEL交替QPS，以及清理时DEL QPS。

结果如下表：


| 引擎   | 内存方案    | 混合 QPS | 虚拟内存（开始 → 峰值 → 结束） | RSS（开始 → 峰值 → 结束） |
| ------ | ----------- | -------: | -------------------------------- | --------------------------- |
| 红黑树 | 系统 malloc |   33,475 | 981.98 → 1131.97 → 1131.97     | 3.79 → 153.77 → 153.77    |
| 红黑树 | 新内存池    |   32,664 | 981.98 → 1181.38 → 981.98      | 3.83 → 202.46 → 3.89      |
| 红黑树 | jemalloc    |   33,841 | 996.36 → 1159.37 → 1159.37     | 6.48 → 165.48 → 60.99     |
| 哈希表 | 系统 malloc |   33,800 | 981.98 → 1137.29 → 1136.29     | 3.80 → 159.06 → 158.06    |
| 哈希表 | 新内存池    |   32,629 | 981.98 → 1190.86 → 982.10      | 3.80 → 211.84 → 3.98      |
| 哈希表 | jemalloc    |   34,288 | 996.36 → 1159.37 → 1159.37     | 6.48 → 170.64 → 51.71     |
| 跳表   | 系统 malloc |   33,956 | 981.98 → 1130.32 → 1130.32     | 3.80 → 152.17 → 152.17    |
| 跳表   | 新内存池    |   32,538 | 982.23 → 1181.62 → 982.23      | 3.83 → 202.49 → 4.13      |
| 跳表   | jemalloc    |   34,308 | 996.36 → 1159.37 → 1159.37     | 6.45 → 163.27 → 43.57     |

本轮新内存池清理后的 RSS 均回到约 4 MiB，混合 QPS 比系统 malloc 低约 2.4%～4.2%；jemalloc 的混合 QPS 高约 1.0%～1.4%，各组五轮结果存在波动。
