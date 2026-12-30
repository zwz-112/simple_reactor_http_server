# Simple Reactor HTTP Server

基于 **C++17、Linux epoll 和非阻塞套接字**的多进程 HTTP 服务器。内核通过 `SO_REUSEPORT` 分发新连接，每个子进程用一个 Acceptor 接收连接，再交给固定的 Reactor 线程处理，直至连接关闭。

项目演示如何移交连接、从 TCP 字节流中识别完整请求，以及在套接字恢复可写后继续发送剩余数据。两个示例路由都在内存中生成 HTML，不依赖磁盘文件、数据库或第三方 HTTP 框架。

[快速开始](#快速开始) · [架构与连接生命周期](#架构与连接生命周期) · [HTTP 行为](#http-行为) · [性能实测](#性能实测) · [复现压测](#复现压测) · [常见问题](#常见问题)

> **仅建议在受控网络或独立网络命名空间中运行。** 默认监听所有 IPv4 接口，缺少请求大小限制、空闲超时和 HTML 转义。

## 快速开始

在 Linux 或 WSL2 的 Linux 终端中进入项目根目录（包含 `reactor_http_server/` 和 `test.js`）。构建需要支持 C++17 的 `g++` 和 POSIX 线程库。以下命令已在 WSL2 Ubuntu、GCC 13.3 上验证。

```bash
g++ -std=c++17 -O2 -pthread reactor_http_server/main.cpp -o server
./server 5005
```

程序接收一个端口参数，正常启动时没有提示。另开一个同环境的终端，用 `curl` 直接访问回环地址。

```bash
curl --noproxy '*' -i http://127.0.0.1:5005/
```

预期响应如下。

```http
HTTP/1.1 200 OK
Content-Type: text/html; charset=utf-8
Server: MyHTTPServer/1.0
Content-Length: 78

<h1>Hello HTTP!</h1><p>Method: GET</p><p>URL: /</p><p>Host: 127.0.0.1:5005</p>
```

首次启动时可检查监听套接字数量。默认配置下，一个实例完全启动后应输出 **16**。

```bash
ss -Hlnt 'sport = :5005' | wc -l
```

在启动服务的前台终端按 `Ctrl+C` 可停止整个前台进程组。父进程只等待子进程退出，不会重启异常退出的子进程。单独终止父进程也不会自动停止子进程。

## 架构与连接生命周期

### 两级连接分发

父进程先 `fork()` 出 16 个子进程。每个子进程独立创建监听套接字，依次启动 16 个 Reactor 线程，最后启动 Acceptor。下图展开其中一个子进程，虚线表示创建关系，实线表示连接的处理路径。

```mermaid
flowchart TB
    P["父进程 · fork / wait"] -.-> W
    P -.-> Others["其余 15 个子进程<br/>结构相同"]
    C["客户端"] -->|TCP 连接| K["Linux 内核 · SO_REUSEPORT"]
    K --> Others
    K --> L
    subgraph W["单个子进程"]
        L["独立监听套接字 · 0.0.0.0:5005"] --> A["Acceptor · accept"]
        A --> D["clientfd % 16"]
        D -->|选中一个线程| R["Reactor 0 至 15<br/>每个线程独占一个 epoll 实例"]
        R --> Read["非阻塞读取 · to_recv"]
        Read --> HTTP["解析 HTTP 并生成响应"]
        HTTP --> Write["非阻塞发送 · to_send"]
    end
```

| 分发层级 | 选择机制 | 作用范围 |
| --- | --- | --- |
| 进程间 | 内核从绑定同一地址和端口的监听套接字中选择一个 | 每条新 TCP 连接 |
| 进程内 | Acceptor 根据 `clientfd % IO_thread_num` 选择 Reactor | 该连接上的全部请求 |

这里使用 **I/O 就绪通知**。线程从 `epoll_wait()` 得知套接字可读或可写后，自己调用 `recv()` 和 `send()`。HTTP 解析与响应生成也在该线程执行。如果加入阻塞式数据库查询，同一 Reactor 上的其他连接也会等待。

### 一条连接如何处理多个请求

1. **接收与移交**。Acceptor 在边缘触发（ET）模式下循环 `accept()`，直到返回 `EAGAIN`。它将新连接设为非阻塞，先插入进程内的 `g_conn_map`，再向所选 Reactor 注册 `EPOLLIN | EPOLLET`。注册失败时撤销表项并关闭连接。
2. **读取与解析**。`to_recv()` 将收到的字节追加到 `recv_buffer`，逐条消费完整请求。若一次读到一条半请求，第一条会立即生成响应，剩下的半条保留到下次可读时继续解析。
3. **有序发送**。响应按请求顺序追加到 `send_buffer`。若此前没有积压，Reactor 立即尝试发送。只有写入遇到 `EAGAIN` 且仍有剩余数据时才订阅 `EPOLLOUT`，写完后取消订阅。
4. **复用与回收**。正常响应发完后继续等待读事件。读到对端半关闭时，尽量发完已有响应再关闭。回收时，Reactor 从 epoll 移除描述符并删除表项，由 `Connection` 析构函数关闭套接字。

### 连接所有权与锁

每个子进程维护独立的 `std::unordered_map<int, Connection>`。`g_conn_mutex` 保护连接表的插入、查找和删除。Acceptor 在同一临界区里先建立表项，再执行 `EPOLL_CTL_ADD`。即使客户端在连接建立后立即发送数据，Reactor 查表时也能看到初始化完成的对象。

注册成功后，只有所属 Reactor 操作该连接的缓冲区并负责回收。它在查表后释放表锁，再执行网络读写和 HTTP 解析。**删除表项会立即析构连接**，此前取得的 `Connection*` 随即失效。若将来加入定时器或业务线程，应把关闭操作交回所属 Reactor，避免其他线程直接删除仍在使用的连接。

### 源码入口与配置

| 文件 | 主要职责 | 可调整项 |
| --- | --- | --- |
| [main.cpp](reactor_http_server/main.cpp) | 创建子进程，在启动 Acceptor 前初始化各 I/O 线程的 epoll 实例 | `process_num = 16` |
| [main1.h](reactor_http_server/main1.h) | 监听、连接分发、事件循环、缓冲区与连接回收 | `IO_thread_num = 16`，`max_events = 6144`，`listen` 的 backlog 为 `65535` |
| [simple_http.h](reactor_http_server/simple_http.h) | `http_parse_request()` 解析请求，`http_build_response()` 生成 HTML | 请求字段容量、路由和响应模板 |

默认共创建 **16 个 Acceptor 和 256 个 I/O 线程**，另有父进程和各子进程的主线程。小规格环境可先调低 `process_num` 和 `IO_thread_num`，修改后重新编译。`max_events` 只限制每次 `epoll_wait()` 返回的事件数量，实际可用连接数还受文件描述符上限和内存影响。

## HTTP 行为

| 请求示例 | 预期结果 |
| --- | --- |
| `GET /`、`GET /index.html` | `200 OK`，回显方法、请求目标和 Host |
| `POST /`，正文为 `name=alice` | `200 OK`，页面包含 `POST Body: name=alice` |
| `GET /missing`、`GET /?id=1` | `404 Not Found`，路由按完整请求目标精确匹配 |
| `PATCH /` | `405 Method Not Allowed`，发送响应后关闭连接 |

```bash
curl --noproxy '*' -i -d 'name=alice' http://127.0.0.1:5005/
curl --noproxy '*' -i http://127.0.0.1:5005/missing
curl --noproxy '*' -i -X PATCH http://127.0.0.1:5005/
curl --noproxy '*' -v http://127.0.0.1:5005/ http://127.0.0.1:5005/index.html
```

最后一条命令在同一 `curl` 进程中连续请求两个页面，可从详细输出观察连接复用。

### 请求边界与部分写入

`http_parse_request()` 依次解析请求行、以空行结束的请求头，以及按长度读取的正文。它返回本次消费的字节数，`to_recv()` 据此定位下一条请求。返回 `-1` 时保留未消费的字节，下次收到数据后从该请求开头重新解析。返回 `-2` 时，根据已识别的方法决定回复 405 或直接断开。

下图展示同一连接上两条请求的处理过程。第二条请求分两次到达，第一次响应也只写出了一部分。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant R as Reactor
    participant H as HTTP 解析器
    C->>R: 完整请求 A 和请求 B 的前半段
    R->>H: 解析 A
    H-->>R: 返回 A 的字节数
    R->>H: 解析剩余字节
    H-->>R: 返回 -1，B 尚未收齐
    R-->>C: 写出部分响应 A
    Note over R: 写到 EAGAIN，保留余量并监听 EPOLLOUT
    C->>R: 请求 B 的后半段
    R->>H: 重新解析完整的 B
    H-->>R: 返回 B 的字节数
    Note over R: 响应 B 排在 A 的剩余数据之后
    R-->>C: 可写时依次发完 A 和 B
    Note over R: 取消 EPOLLOUT，继续监听 EPOLLIN
```

### 实现边界

- **方法与正文**。解析器识别 GET、POST、PUT 和 DELETE。只有 POST 和 PUT 按 `Content-Length` 读取正文。首页将所有非 GET 的已识别方法显示为 POST，PUT 和 DELETE 不会修改或删除资源。
- **连接与协议**。支持同一连接上的连续请求和简单流水线请求。未处理 `Connection: close` 的关闭语义，不支持分块传输或 TLS。部分格式错误会直接断开连接。
- **资源与输入**。正文按声明长度等待接收，最多复制 4,095 字节到正文数组。生成 HTML 时，模板与回显内容共用 4,096 字节的缓冲区，长正文可能被截断，GCC 会对此发出 `-Wformat-truncation` 警告。字段容量不会限制连接上的收发缓冲区增长。

## 性能实测

以下为 **Q3 版本历史测试**。两组测试使用同一服务端二进制，客户端和服务端在同一台 Ubuntu WSL2 主机上通过回环地址访问 `GET /index.html`。请求头使用 `Host: localhost:5005`，响应正文为 88 字节。每档只运行一次，结果包含压测端和系统调度的影响，不能据此推算独立部署时的容量上限。

### k6 长连接测试

k6 v0.52.0 与服务端共享 32 个逻辑处理器和 7.6 GiB 内存。每轮升压 30 秒、保持 90 秒、降压 30 秒。每个虚拟用户（VU）串行发起请求，每次迭代休眠 10 ms。保持期 RPS 按该阶段请求数除以 90 秒计算，延迟取 `http_req_duration`。

| 目标 VU | 保持期 RPS | 保持期 P95 | 保持期 P99 | 全程 P99 | 全程阈值 |
| ---: | ---: | ---: | ---: | ---: | --- |
| 5,000 | 71,283 | 32.10 ms | 62.21 ms | 57.74 ms | 通过 |
| 8,000 | 66,707 | 49.09 ms | 96.50 ms | 90.39 ms | 通过 |
| 10,000 | 64,215 | 46.38 ms | 108.58 ms | 101.41 ms | P99 超标 |
| 15,000 | 61,409 | 33.45 ms | 82.72 ms | 79.82 ms | 通过 |
| 20,000 | 58,806 | 34.44 ms | 66.68 ms | 85.07 ms | 通过 |

五轮共完成 **48,977,843 次请求**，状态码均为 200 且响应体非空。10,000 VU 档的全程 P99 超过脚本设定的 100 ms 上限，因此 k6 返回退出码 99。20,000 VU 档在保持期平均每秒完成 58,806 次请求，这个数字描述的是 20,000 个虚拟用户按脚本循环访问时的吞吐量。实际同时在途的请求数会随响应时间和迭代间隔变化。

[测试环境与原始记录](q3-sweep-UCTFSPKh/README.md) · [完整指标 CSV](q3-sweep-UCTFSPKh/results.csv)

### wrk2 定速测试

固定 512 条连接、8 个发压线程，每档持续 45 秒。下表选取三档。实测 RPS 取全程 `Requests/sec`，校正 P99 从计划发送时刻起算，包含请求迟发的时间。

| 目标 RPS | 实测 RPS | 达成率 | 校正 P99 |
| ---: | ---: | ---: | ---: |
| 100,000 | 99,414 | 99.41% | 2.56 ms |
| 200,000 | 198,812 | 99.41% | 4.06 ms |
| 250,000 | 235,537 | 94.21% | 4.91 s |

目标从 20 万提高到 25 万 RPS 时，校正 P99 从毫秒级升至秒级，测试系统出现明显积压。wrk2 按目标速率发压，k6 按虚拟用户数发压，两组延迟和吞吐量应分别解读。wrk2 记录了套接字错误和非 2xx/3xx 响应统计，未逐条校验响应正文。

[全部八档与复测说明](wrk2-q3-zjhxUgOU/README.md) · [完整指标 CSV](wrk2-q3-zjhxUgOU/results.csv)

## 复现压测

### 使用当前编译的服务端

先完成快速开始中的编译。以下命令从项目根目录执行，脚本会在独立命名空间内自行启动服务。需要 Bash、k6、curl、`iproute2`、`util-linux` 和常用 GNU 命令，系统须允许 `unshare` 创建用户、网络和 PID 命名空间，文件描述符硬上限须至少为 65,536。

```bash
# 冒烟测试，5 个 VU 共执行 20 次迭代，禁用连接复用
SERVER_BIN=server bash bench-netns.sh smoke

# 长连接测试，先用较小负载验证环境
SERVER_BIN=server TARGET_VUS=100 bash bench-netns.sh full
```

[bench-netns.sh](bench-netns.sh) 默认启动 `q2`，请显式指定 `SERVER_BIN=server` 来测试刚编译的程序。`full` 使用 [test.js](test.js)，未设置 `TARGET_VUS` 时默认为 10,000。每轮生成独立的 `bench-smoke-*` 或 `bench-full-*` 目录，保留程序校验值、服务端日志、k6 输出和 TCP 计数器增量。

| 检查项 | 判定方式 |
| --- | --- |
| 冒烟测试 | `http_req_failed` 为零，脚本输出 `Exit code: 0` |
| 长连接测试 | 全程 P95 < 50 ms、P99 < 100 ms、请求失败率 < 0.1%、地址分配错误为零，并采集到保持期请求 |
| 保持期吞吐量 | 取 `http_reqs{phase:steady}` 的请求总数除以 90 秒。例如 5,292,538 ÷ 90 ≈ 58,806 RPS |

长连接测试将单次请求超时设为 **3 秒**。其中“成功且响应时间小于 100ms”是单独的检查项。一个耗时 120 ms 的 HTTP 200 请求会使这项检查失败，但仍可成功完成，也不会计入 `timeout_errors`。

如果环境禁止 `unshare`，可先手动启动 `./server 5005`，再在同一个 Linux 网络环境中执行以下命令。此方式直接使用当前环境的网络设置。

```bash
NO_PROXY='*' TARGET_VUS=100 k6 run test.js
```

### 复测历史 wrk2 结果

以下命令使用归档目录内的 `q3` 和 `wrk2`，三个参数分别是目标 RPS、连接数和持续秒数。脚本会先检查文件校验值和 16 个监听套接字。

```bash
cd wrk2-q3-zjhxUgOU
bash run.sh 200000 512 45
```

## 常见问题

| 现象 | 建议检查 |
| --- | --- |
| 编译时报找不到 `main.cpp` | 从项目根目录编译 `reactor_http_server/main.cpp`。如果已进入源码目录，直接编译 `main.cpp`。 |
| 监听数量超过 16 | 用 `ss -lntp 'sport = :5005'` 查看是否残留上一轮的进程。同一用户启动的多个实例可能通过 `SO_REUSEPORT` 共享端口。 |
| 返回 405 | 检查是否使用了 `curl -I`。它发送 HEAD 请求，当前解析器未支持该方法。获取 GET 响应头和正文请用小写 `-i`。 |
| 终端未显示错误，但 k6 报失败 | 检查本轮目录里的 `result.txt`、`k6_error.log` 和 `server.log`。脚本把 k6 的标准错误重定向到了文件。 |
| `unshare` 或 `ulimit` 失败 | 确认环境允许创建用户和网络命名空间，并用 `ulimit -Hn` 检查文件描述符硬上限。可先用手动启动方式进行小规模验证。 |
