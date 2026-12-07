# Redis Cluster 迁槽按槽合并读取演示

演示应用在槽迁移期间读取同槽会话键：页面不再为每个键单发 GET，而是把整批键
**按 Redis 槽分组，同槽多个键合并为一条 MGET**（槽归属已知且稳定时一次往返
读完）；不同槽的分组并行推进。迁槽中 MGET 收到 `TRYAGAIN` 时按剩余时限拆组
（二分递归到单键 MGET）或回退逐键 GET；`ASK` 不改槽归属，在目标连接上先发
`ASKING` 再紧接原读命令；`MOVED` 更新槽归属后重读。所有队列、收发与重试共用
从批读受理起的同一个时限，超时按键独立报告。页面统计实发 GET / MGET 次数与
实际新开连接数（共用连接只计一次），结果按输入顺序返回并保留重复键与完整
访问路径。

```
浏览器 ──► Flask (app/web.py) ──► Demo.read_batch ──► ClusterReader.read_batch
                                   │                       │
                                   │            按 slot 分组（不同槽线程并行）
                                   │                       ▼
                                   │            每组一条 MGET（共享 deadline / 连接池）
                                   │             ├─ 数组元素是 bulk → 已确认 hit，保留
                                   │             ├─ nil / 错误元素 → 逐键 GET 核验语义
                                   │             ├─ TRYAGAIN → 二分拆组递归 MGET
                                   │             ├─ ASK   → 目标连接 ASKING+原命令，不改归属
                                   │             └─ MOVED → 更新槽归属，换地址重读
                                   ▼
                        redis-1/2/3 (3 master, 16384 slots, 槽 1407)
```

* 三个 master 节点由 `scripts/cluster-init.sh` 用 `redis-cli --cluster create` 组建。
* 样例键 `{account}:1000` 与 `{account}:1001` 因 hash tag 落在同一个槽（1407，
  属于 node1）；另有同槽的不存在键 `{account}:missing` 与非字符串夹具
  `{account}:session-list`（Redis LIST，`LPUSH` 两个成员），用于混读
  “不存在 vs 非字符串”。
* 迁移只搬一个键后，槽仍处于 MIGRATING/IMPORTING。实测 Redis 8.12 的服务端
  路由对**多键 MGET**有特殊判定：源节点统计本组键在本地存在/缺失数量——
  只要一组里既有仍在源节点的键、又有已搬走（或本就不存在）的键，就回
  `-TRYAGAIN Multiple keys request during rehashing of slot`；整组键全部
  缺失时才回 `ASK`。因此四键混读（已搬 1000 / 未搬 1001 / 不存在 / LIST）的
  第一条 MGET 必然 TRYAGAIN，客户端拆组后：未搬键与 LIST 在源节点由单键
  MGET 应答（LIST 在 Redis 8 的 MGET 中被折叠成 nil），已搬键与不存在键走
  `ASK → ASKING + MGET` 到 node2。
* Redis 8.12 的 `MGET` 对“键不存在”和“值是非字符串类型”**都回 nil**
  （`src/t_string.c` 的 `mgetCommand`：`o == NULL || o->type != OBJ_STRING
  -> addReplyNull`）。所以 nil 项一律再用原 `GET` 语义核验：`GET` 回 nil 为
  `miss`，`GET` 回 `-WRONGTYPE ...` 为 `error`；MGET 已确认的 bulk 命中
  直接保留、不重复读取。
* `ASK` 不改槽归属；`MOVED` 才更新本地槽表。一次批读从 `Demo.read_batch`
  受理时创建绝对 deadline，连接建立、每次收发、拆组递归与 GET 回退全部以它
  为上限；已确认结果不受后续超时影响，仍在途的键各自收敛为 `timeout`。
* 批内连接池按 `host:port` 复用一条 TCP 连接并串行化命令，MGET、拆组子
  MGET、GET 回退、ASKING 流水线共用同一连接；统计的 `connections` 是实际
  新建 socket 数，共用只计一次。

## 运行

### Docker Compose（目标交付方式）

```bash
docker compose up --build
# 打开 http://127.0.0.1:8080
```

服务：`redis-1/2/3`(容器内 6379，宿主端口 7001-7003 / 总线 17001-17003) →
`cluster-init`（一次性组建集群、写入样例键与 LIST 夹具）→ `web`(8080，
gunicorn 1 worker / 8 threads)。`web` 只在集群 `cluster_state:ok` 且 16384
槽全部分配后启动。停止并清空数据：

```bash
docker compose down -v
```

> 本仓库改动已用 Docker Compose v2.32.4 执行 `docker compose config` 校验通过
> （镜像 `redis:8.12.1-alpine`、构建上下文、环境与端口渲染正确）。在本次
> 开发沙箱内没有 docker daemon、无 root 且禁止 unprivileged user namespace，
> 无法实际 `docker compose up`；等价的原生全链路实测见下文“实测结果”
> （使用与镜像完全相同的 Redis 8.12.1 源码编译产物，Web 分别用 Flask
> dev server 与 gunicorn 27 / 1 worker 8 threads 运行）。

### 无 Docker 的等价环境（本仓库中实际实测用）

```bash
# 需要 redis-server / redis-cli 8.x、python3 + flask（gunicorn 可选）
export REDIS_SERVER=/path/to/redis-server REDIS_CLI=/path/to/redis-cli
tests/local_up.sh          # 起 7001-7003 三节点集群 + 8080 的 Flask
tests/reset_cluster.py     # 随时把槽/样例键恢复为初始状态
```

页面操作顺序：`迁移下一个键`（点一次只搬 `{account}:1000`）→ 保持默认四键
（或自行输入同槽/跨槽键名）点 `合并读取（MGET）` → `提交槽归属` → 再读 →
`重置演示` 可重复实验。默认输入
`{account}:1000, {account}:1001, {account}:missing, {account}:session-list`
正好覆盖稳定槽、只搬一键、不存在键与非字符串键混读。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 演示页面 |
| GET | `/api/status` | 阶段、槽、归属、已搬键、迁移日志 |
| GET | `/api/cluster` | 每个节点自报的槽归属 / 槽内键数 / migrating-importing 标志（解析 `CLUSTER NODES` 标记） |
| POST | `/api/migrate-next` | 搬下一个尚未搬的样例键（首次调用会建立 IMPORTING/MIGRATING） |
| POST | `/api/commit-slot` | 在所有节点提交槽归属到目标；未搬的键从源节点删除并返回 `dropped` |
| POST | `/api/read` | `{"keys": [...], "timeout_ms": 1500}`，按槽合并读取，按输入顺序返回逐键结果 |
| POST | `/api/reset` | 恢复初始状态（槽归源节点、样例键只在源节点、重建 LIST 夹具） |
| GET | `/healthz` | 健康检查 |

`/api/read` 每个结果含：`key`、`slot`、`status`（hit/miss/timeout/error）、
`value`、`error`、`mode`（`mget` = MGET 直接确认；`get` = 纯逐键 GET；
`mget+get` = MGET 回 nil/错误后经 GET 核验）、`hops`（按时间顺序的完整实际
访问路径标记：`MGET host:port` / `GET host:port` / `ASK host:port` /
`ASKING host:port` / `MOVED host:port` / `TRYAGAIN host:port`）、
`connections`（该键路径涉及的不同端点连接数）、`served_by`（最终应答节点）。
重复键作为独立结果返回，MGET 参数中保留重复键。

`summary` 含计数：`requested`、`hit`、`miss`、`timeout`、`error`、
**`mget_count`（实发 MGET 命令数）**、**`get_count`（实发 GET 命令数）**、
`asking_count`、`tryagain_count`、**`connections`（本批实际新开 TCP 连接数，
按地址去重、共用只计一次）**、`slot_groups`、`distinct_slots`、
`elapsed_ms`、`timeout_ms`。

## 关键实现

* `app/resp.py` — 最小 RESP2 客户端；`NodeConnection` 的每次收/发都以同一个
  绝对 deadline 为上限；`commands()` 把多条命令一次写入同一 socket
  （ASKING+读命令）；新增 `on_sent` 回调，在每条逻辑命令写入前上报命令名，
  用于精确统计实发 GET/MGET/ASKING。
* `app/cluster_reader.py` —
  * `read_batch(keys, deadline=...)`：从受理时刻的单一 deadline 出发，按
    `key_slot` 分组，单组直接执行、多组用线程池并行；返回输入顺序的
    `GetResult` 列表与 `WireCounters`。
  * `WireCounters`：线程安全的 GET/MGET/ASKING/TRYAGAIN/新开连接计数。
  * `BatchConnectionPool` / `SharedConnection`：批内按地址共享连接、加锁
    串行化、失败丢弃重开（重开计入新连接）。
  * `_mget_subgroup`：MGET 重定向循环（ASK 跟随但不改槽表、ASKING 与原
    MGET 同连接背靠背；MOVED 更新 `SlotMap` 后重读）；成功数组中 bulk 定
    hit，nil/错误元素交 `_get_one` 做原 GET 语义核验；收到 TRYAGAIN 时二分
    递归拆组（剩余预算低于 30ms 或单元素时直接逐键 GET）。
  * `_get_one` / `masked_get`：保留原 ASK/MOVED 重定向 GET 引擎，现走共享
    池与共享 deadline；非重定向错误（如 WRONGTYPE）原样收敛为 `error`。
  * 超时在各层收敛为逐键 `timeout`，已确认结果保留；拓扑/协议问题为
    `error`，三者分开统计。
* `app/demo.py` — 阶段状态机、迁移编排与 `read_batch`（时限钳制、受理
  deadline、汇总新计数）；`_owner_label` 除精确地址/唯一端口匹配外，还会把
  Compose 服务名 DNS 解析为容器 IP 再匹配 `CLUSTER SLOTS` 报告地址；
  `/api/cluster` 的迁移标志改由 `CLUSTER NODES` 的 `[slot->-id]` /
  `[slot-<-id]` 标记解析。
* `app/migrate.py` — `SETSLOT IMPORTING/MIGRATING`、`MIGRATE key host port
  0 5000 REPLACE`、提交时目标先自任槽主（提升 config epoch，gossip 让其他
  节点接受），再逐节点 `SETSLOT NODE`；重置时先清空旧主槽内键、再用
  IMPORTING + 自任做 epoch 提升。
* `app/web.py` — Flask 路由与 JSON API；`app/templates` + `app/static` 为
  单页 UI：汇总栏展示 MGET/GET/新开连接/TRYAGAIN/ASKING 计数，表格新增
  序号与“读取方式”列，路径标签按 MGET/GET/ASK/ASKING/MOVED/TRYAGAIN 着色，
  重复键有标记。
* `scripts/cluster-init.sh`、`tests/local_up.sh` — 组建集群并播种两个字符串
  样例键与 LIST 夹具 `{account}:session-list`。

## 测试

```bash
python3 tests/test_resp.py          # 槽计算、RESP 编解码、ASK/MOVED 解析、时限生效
python3 tests/test_batch_reader.py  # 脚本化假 Redis：稳定合并/nil 语义/重复键/
                                    # TRYAGAIN 拆组/全缺失 ASK-MGET/MOVED 更新/
                                    # 共享时限超时/已确认结果保留/多槽并行（8 组场景）
python3 tests/e2e.py                # 对运行中的 demo 全链路：稳定混读 → 只搬一键
                                    # → 提交 → 超时 → 重置（含计数与路径断言）
```

`tests/e2e.py` 会先用 `/api/reset` 复位并重建 LIST 夹具，因此可反复执行；
默认打 `http://127.0.0.1:8080`，也可传其他 base URL（如 gunicorn 的 8081）。

## 实测结果（本机，Redis 8.12.1 官方 release tarball 源码编译，3 master；
Python 3.11 + Flask 3.1.3；e2e 另在 gunicorn 27 `--workers 1 --threads 8`
下完整跑过一遍）

三个要求场景均为真实集群实测，默认四键批
`[{account}:1000, {account}:1001, {account}:missing, {account}:session-list]`
（槽 1407）：

1. **稳定槽（idle，归属 node1=127.0.0.1:7001）**：
   `summary = {mget_count:1, get_count:2, connections:1, tryagain:0,
   asking:0, hit:2, miss:1, error:1}`，耗时约 0.6–1.0 ms。一条 MGET 携带全部
   四键；两个 nil 项各发一条 GET 核验：`{account}:missing` → `miss`，
   `{account}:session-list`（LIST）→ `error: WRONGTYPE Operation against a
   key holding the wrong kind of value`。四行 `connections` 均为 1，MGET 与
   两条 GET 共用同一条 TCP 连接（假服务器日志确认同一 conn id）。
   重复键 `[1000,1000]`：1 条 MGET（参数保留重复键）、0 GET、1 连接、
   两个有序 hit。跨槽批 `["foo"(slot 12182→node3), "{account}:1000"(1407
   →node1)]`：2 个槽分组、2 条 MGET、1 条 GET（foo 不存在）、2 条新连接，
   结果按输入顺序为 miss/hit，分别由 node3/node1 应答。

2. **只搬一键（`/api/migrate-next` 搬 `{account}:1000`，槽处于
   MIGRATING/IMPORTING，归属表仍为 node1）**：同一四键批实测
   `summary = {mget_count:9, get_count:3, asking_count:3, tryagain_count:3,
   connections:2, hit:2, miss:1, error:1}`，耗时约 1.1–1.4 ms。
   计数与拆分阶梯完全符合源码语义：1 条四键 MGET → TRYAGAIN；两个二键半组
   各 TRYAGAIN（共 3 次）；四个单键 MGET（1000/1001/missing/LIST 在源
   node1）；其中 1000 与 missing 在源全部缺失，各走 `ASK` 并在 node2 同
   连接 `ASKING+MGET`（+2 条 MGET、+2 次 ASKING）。nil 核验产生 3 条 GET：
   missing 的 GET 链为 node1 `GET`→`ASK`→node2 `ASKING+GET`→nil（2 条
   GET、1 次 ASKING），LIST 在 node1 `GET` 直接得到 WRONGTYPE（1 条 GET）。
   最终：1000 hit 自 node2（路径含 `TRYAGAIN×2 → ASK node1 → ASKING
   node2 → MGET node2`，行连接数 2）；1001 hit 自 node1（单键 MGET 直达，
   行连接数 1）；missing miss 自 node2（`mget+get`，行连接数 2）；LIST
   WRONGTYPE error 自 node1（`mget+get`，行连接数 1）。整批实际只新开
   node1、node2 两条连接，后续所有命令复用。`/api/cluster` 正确显示
   node1 `migrating=true`、node2 `importing=true`。

3. **不存在与非字符串混读**：即上述两场景中的 missing 与 session-list；
   稳定态与迁槽态都能把 nil 拆成 `miss` 与 `WRONGTYPE error`，且错误文本
   与原 GET 语义一致。提交槽归属后 LIST 未随槽搬迁，故首批在新主 node2 上
   表现为 miss（符合“只搬样例键”的演示取舍）；重置后回到 node1 再次复现
   WRONGTYPE。

其余回归：提交后首批四键 `mget=2`（源一条 MOVED + 目标一条 MGET）、
`get=3`、`connections=2`，1000 路径为 `MGET node1 → MOVED node1 → MGET
node2`，未搬的 1001 在提交时被删除并出现在 `dropped`；第二次读
`[1000,1001]` 为 `mget=1,get=1,connections=1` 直达 node2。暂停 node2
（`CLIENT PAUSE 4000`）后以 200 ms 时限读两键：2 个 `timeout`、
`mget=1, connections=1`、总耗时 200.6 ms；暂停窗口过后读取恢复 hit。

* `python3 tests/test_resp.py`：全部通过。
* `python3 tests/test_batch_reader.py`：8 组脚本化假 Redis 场景、40+ 断言
  全部通过（含上述计数阶梯的逐命令序列、MOVED 后第二批直达、共享 deadline
  0.251 s 超时、MGET 已确认 hit 在后续 GET 超时时保留）。
* `python3 tests/e2e.py`：在 Flask(8080) 与 gunicorn(8081) 上均
  `all e2e checks passed`（50+ 检查）。
* 并发突发：12 个并发四键混读请求同时打向 Flask 与 gunicorn，各 12/12
  返回与稳定态计数完全一致的结果，gunicorn 错误日志无 traceback。

## 待补事项 / 已知限制

* **Docker 全链路未在本沙箱实跑**：环境内无 `docker`/daemon、无 root、
  `unshare -Ur` 被拒（无法 rootless dockerd）。已用 Compose v2.32.4
  `docker compose config` 校验编排文件，并在宿主上用 Redis 8.12.1 同源码
  编译产物 + Flask/gunicorn 按 compose 的环境与进程模型完成全部实测；在有
  Docker 的机器上执行一次 `docker compose up --build` 即可做最终确认（尤其
  首次构建拉取 `python:3.12-slim` / `redis:8.12.1-alpine`）。
* 容器网络中 `CLUSTER SLOTS` 返回容器 IP；逐跳路径按实际 `IP:port` 展示
  （这是“实际访问路径”的本意）。归属名展示已通过“配置服务名 DNS 解析 →
  容器 IP 匹配”修正，页面节点高亮与 `/api/status.owner` 在 compose 网络下
  应显示 node1/2/3；仍建议在真实 Docker 环境目测一次。
* 提交槽归属时，未搬的样例键会被删除（Redis 不允许源节点带键交出槽）。这是
  演示中“只搬一键”刻意的取舍：若需保留，应在提交前把它们也 `MIGRATE` 走。
  LIST 夹具 `{account}:session-list` 不属于迁移样例，提交后留在源节点，
  因此提交后对它的读取会在新主上得到 miss；重置会恢复基线并重建夹具。
* 演示是单进程（compose 中 gunicorn 1 worker），槽归属表与阶段状态都在进程
  内；多 worker 时各 worker 会各自收到并处理 MOVED/ASK，语义仍正确但页面
  统计不是全局聚合（每请求计数本身独立准确）。
* 未做鉴权/TLS；集群总线保护模式与 `protected-mode` 仅为本地演示关闭。
