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
| 主从同步      | 快照全量同步、切换期间的写操作缓存，以及建立主从关系后的实时同步  |
| eBPF 辅助同步 | 使用 uprobe 捕获修改操作，通过 BPF ring buffer 将事件交给同步程序 |
| 内存管理      | 内存池及可选的 jemalloc 接入                                      |

红黑树、哈希表和跳表是底层存储引擎的选择，对外提供统一的 KV 命令接口。

## 快速开始

### 环境与依赖

- Linux：运行时使用 epoll、eBPF 和 bpffs。
- Clang：项目采用 C11，以下示例使用 Clang 构建。
- CMake 3.16 或更新版本。
- 开发库：liburing、libbpf、libelf、zlib，以及 POSIX 线程支持。
- `redis-cli`：用于下面的基本命令示例。

同步程序使用 libbpf 的 `bpf_program__attach_uprobe_multi` 接口，运行环境需要支持 multi-uprobe 和 BPF ring buffer。服务端启动时会自动启动同步程序，因此单实例运行也需要准备 BPF 环境。

Ubuntu / Debian 系环境可以通过以下命令安装构建依赖和示例客户端；具体软件包版本以所用发行版为准：

```bash
sudo apt update
sudo apt install build-essential clang cmake liburing-dev libbpf-dev libelf-dev zlib1g-dev redis-tools
```

### 编译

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

编译完成后，为同步辅助程序授予加载 BPF 程序和挂载 uprobe 所需的权限：

```bash
sudo setcap cap_bpf,cap_perfmon,cap_sys_ptrace=ep kvstore_sync
```

以上路径对应本机的 Debug 构建；若仓库位于其他目录，或构建的是 Release 版本，请相应替换可执行文件路径。每次重新编译 `kvstore_sync` 后都需要重新执行 `setcap`。

### 准备运行环境

以下示例使用 `sudo` 启动服务端及其同步子进程，以便加载 BPF 程序、挂载 uprobe 和访问 BPF map。

先检查 bpffs 是否已挂载：

```bash
findmnt -t bpf /sys/fs/bpf
```

如果没有挂载，执行：

```bash
sudo mount -t bpf bpf /sys/fs/bpf
```

创建程序固定 BPF map 所需的目录（服务端使用 `/sys/fs/bpf/kvstore/sync_app_...` 路径）：

```bash
sudo mkdir -p /sys/fs/bpf/kvstore
```

如果不使用 root，而是以普通用户 `user` 启动服务端，还需要让该用户能进入 bpffs 并在目录中创建 BPF map：

```bash
sudo chmod 711 /sys/fs/bpf
sudo mkdir -p /sys/fs/bpf/kvstore
sudo chown user:user /sys/fs/bpf/kvstore
```

使用其他账户时，请把 `cao:cao` 替换为实际的用户名和用户组。完成后，按下一节创建配置，并在启动命令中去掉 `sudo`。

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
kvdb = autordb
EOF

cd run/single
sudo ../../bin/debug/kvstore_server server.conf
```

该配置使用红黑树存储，在 `8000` 端口提供服务，并在启动时查找当前运行目录下最新的快照文件。首次运行时没有快照，会从空数据库开始。

快照和 AOF 文件写入进程的当前工作目录。多个实例应使用不同的运行目录和监听端口。

主服务和同步辅助程序的诊断日志默认分别写入
`/tmp/kvstore-logs/kvstore_server_<端口>_<PID>.log` 和
`/tmp/kvstore-logs/kvstore_sync_<端口>_<PID>.log`。可在启动前设置
`KVSTORE_LOG_DIR` 指定日志目录。日志只记录同步阶段、连接和异常摘要，
不逐条记录业务 SET/DEL；文件打开失败时退回标准错误输出。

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

命令定义见 [command.h](server_app/include/command.h)，执行逻辑见 [kvstore.c](server_app/src/kvstore.c)。

### 服务端配置

服务端接收一个配置文件路径参数，文件使用 `key = value` 格式，不需要 INI 分节。


| 配置项      | 默认值 | 含义                                                                      |
| ----------- | ------ | ------------------------------------------------------------------------- |
| `startPort` | `8000` | 起始监听端口                                                              |
| `portCount` | `10`   | 连续监听的端口数量；快速开始中设为`1`                                     |
| `netMode`   | `0`    | 网络模式配置字段；当前实际入口由编译期`NETWORK_SELECT` 决定，使用 Reactor |
| `structure` | `0`    | 存储引擎：`0` 红黑树、`1` 哈希表、`2` 跳表                                |
| `aof`       | `0`    | AOF 开关：`0` 关闭、`1` 开启                                              |
| `kvdb`      | 未设置 | 启动时加载的数据文件，未设置时不加载                                      |

`kvdb` 支持以下取值：

- `autordb`：在当前工作目录中选择数字文件名前缀最大的 `.rdb.kv` 文件。
- `auto`：优先选择数字文件名前缀最大的 `.aof.kv` 文件；没有 AOF 文件时再查找快照。
- 具体文件名：加载指定的 `.rdb.kv` 或 `.aof.kv` 文件。

快照文件使用项目自身的序列化格式。当前 `SET`、`DEL` 执行路径中的 AOF 日志追加调用被注释，因此快速开始使用快照恢复；开启 AOF 模块不代表后续修改已记录到日志。

### 主从同步示例

分别在独立运行目录启动两个实例，使用相同的存储引擎配置，将监听端口设为 `8000` 和 `8500`，并把 `portCount` 都设为 `1`。

两个实例启动后，在另一个终端将 `8500` 实例连接到主机：

```bash
redis-cli -h 127.0.0.1 -p 8500 REPLICAOF 127.0.0.1 8000
redis-cli -h 127.0.0.1 -p 8000 SET sync-demo hello
redis-cli -h 127.0.0.1 -p 8500 GET sync-demo
```

主从同步由全量快照、切换期间缓存的写操作和后续实时操作三个阶段组成。从机读取需要等待同步完成。

解除主从关系：

```bash
redis-cli -h 127.0.0.1 -p 8500 REPLICAOF NO ONE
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

主从同步期间，服务端负责快照和切换期间的操作缓存；同步辅助进程通过 eBPF 获取修改事件，并参与后续数据同步。两个进程通过 Unix Domain Socket 和 BPF map 交换数据或状态。

## 测试

测试工具通过 [test.ini](test.ini) 选择测试模式。从项目根目录执行：

```bash
./bin/debug/test_tool test.ini
```

运行前需要启动对应的服务端实例，并根据实际地址修改测试配置。仓库中的 `test.ini` 默认使用 `mode = 3`，即主从同步测试。


| `[common]` 中的 `mode` | 测试内容                                         | 对应配置节 |
| ---------------------- | ------------------------------------------------ | ---------- |
| `1`                    | 初始数据填充及混合`SET` / `GET` / `DEL` 压力测试 | `[memory]` |
| `2`                    | 写入数据、关闭服务端、重启后读取持久化数据       | `[store]`  |
| `3`                    | 全量同步、切换期间增量同步及实时同步验证         | `[sync]`   |

测试会写入或删除数据，主从同步测试会执行 `FLUSHALL`，请使用独立测试实例。

### 内存压力测试

将 `test.ini` 的 `[common]` 中的 `mode` 设为 `1`，并配置：

```ini
[memory]
ip = 127.0.0.1
port = 8000
startCount = 1000
requestCount = 1000
```

启动 `8000` 端口的服务端后运行测试工具。工具输出数据填充、混合操作和清理阶段的执行情况，以及内存压力测试报告。

### 快照持久化测试

将 `mode` 设为 `2`，并配置：

```ini
[store]
ip = 127.0.0.1
port = 8000
rdb = 1
count = 1000
```

1. 使用 `aof = 0`、`kvdb = autordb` 启动独立测试实例。
2. 运行测试工具；工具写入数据后会发送 `SHUTDOWN`。
3. 等待服务端退出，在原运行目录使用原配置重新启动服务端。
4. 回到测试工具终端按回车，继续读取验证，并检查报告中的验证条数和结果。

`rdb = 0` 会选择工具中的 AOF 测试分支，其日志记录行为见前面的 AOF 说明。

### 主从同步测试

将 `mode` 设为 `3`。仓库默认配置使用一台主机和三台从机：

```ini
[sync]
masterIp = 127.0.0.1
masterPort = 8000
slaves = 127.0.0.1:8500,127.0.0.1:9000,127.0.0.1:9500
fullCount = 100000
incrCount = 30000
steadyCount = 100000
```

先在独立运行目录启动 `8000`、`8500`、`9000`、`9500` 四个实例，配置相同的存储引擎，并将 `portCount` 设为 `1`。测试工具会自动触发从机执行 `REPLICAOF`，无需提前建立主从关系。

也可以将 `slaves` 改为一个地址，只测试一台从机。`fullCount` 控制全量数据规模，`incrCount` 控制切换期间的增量操作规模，`steadyCount` 控制主从关系建立后的实时操作规模。

测试结束后检查每台从机的阶段验证结果、环境恢复报告和“最终结果”。工具会尝试清空测试数据，并把从机恢复为独立主机。
