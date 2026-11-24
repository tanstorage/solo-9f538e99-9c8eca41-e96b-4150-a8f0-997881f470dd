# 双出口 VXLAN 演练（dual-egress VXLAN drill）

模拟虚拟机迁移到新宿主机后的出口切换：按 **(VNI, 目的 MAC)** 绑定/改绑出口，
积压在旧出口、尚未发出的帧会随改绑整体转到新隧道，与后续帧一起按入队顺序各发一次。

## 架构

```
                ┌──────────── FastAPI (/docs) ────────────┐
 注入帧 ──────► │ 绑定表 (vni,dst_mac) → egress            │
 绑定/改绑 ───► │ 待发队列：仅元数据，帧正文落本地临时盘     │
                │                                          │
                │  egress A ──VXLAN/UDP──► receiver A :4789 │
                │  egress B ──VXLAN/UDP──► receiver B :4790 │
                └──────────────────────────────────────────┘
                              │ 段文件
                              ▼
                    本地临时盘 SPOOL_DIR
```

### 待发队列落盘（spill-to-disk）

暂停出口做满载压测时，投帧仍按各出口**帧数上限**受理，但两路待发内层帧的**正文**
不再驻留内存：

- 每个受理批次在工作线程里逐帧构建、分块流式写入 `SPOOL_DIR` 下的一个段文件，
  内存里只保留 `FrameRef`（段 id、偏移、长度、VNI、双 MAC、序号）等小元数据；
- 发送时按 `FrameRef` 从盘上读回一帧、立即 VXLAN 封装并 UDP 发出，读完即释放；
- **内存预算 2 MiB**：两路待发内层帧正文（设计上为 0，正文全在盘上）与全部读写
  缓冲（有界写信号量 + 全局字节计量表 `_ram_gauge`）之和不超过
  `MEMORY_BUDGET = 2 MiB`；
- **磁盘上界**：连续收发时所有临时文件（含尚未提交的 `.part` 批次）总大小不超过

  ```
  (EGRESS_A_CAPACITY + EGRESS_B_CAPACITY) × MAX_INNER_FRAME_LEN + 2 MiB
  ```

  其中 `MAX_INNER_FRAME_LEN = 1422`（14 字节以太网头 + 8 字节测试载荷头 + 1400
  字节载荷上限）。未提交批次按最坏情形在写入前预留磁盘预算，提交后改记实际字节，
  失败则删除 `.part` 并释放预留。

### 改绑、顺序与并发

- 每个出口按 `(vni, dst_mac)` 维护**独立队列** + 轮询调度；改绑只摘下该目的的队列
  对象整体挂到新出口——**O(1)，不扫描其他目的的积压，也不读写任何帧正文**，
  段文件只做字节记账的重新归属。
- 一把 `asyncio.Lock` 串行化入队/出队/改绑；帧正文的磁盘读写在锁外、工作线程中
  进行。**一路等盘时，另一路已备好的帧照常经 UDP 发出**；同一出口内，某个目的
  正在读盘也不会卡住轮询，其他目的的帧照常发送。
- 读盘途中可以改绑：帧从**发出时**绑定的出口走（发送前在锁内查当前属主，`sendto`
  同步无 await）。同目的在途帧未发完前，其后续帧不会被调度，保证该目的每帧
  **恰好发一次、按入队顺序**。
- 同一目的的注入按目的串行化（每目的一把注入锁），保证并发批次的入队顺序；
  不同目的仍并行落盘。
- 容量检查先于任何移动：新出口装不下该目的全部待发帧（含在途与写盘预留）→
  拒绝改绑，原绑定和两边队列保持不变。
- 暂停只闸住本出口的发送循环，另一出口照常发送；暂停期间积压的帧仍可被改绑。

### 写盘失败语义

写盘任一步失败 → **拒绝整批**：删除部分段文件，不向队列提交任何帧，
**失败批次不占队列容量，也不消耗自动序号**，可立即用相同参数重投。
API 返回 `507 Insufficient Storage`；容量不足/无绑定仍返回 `409`。

## 启动

```bash
# Docker Compose（SPOOL_DIR 挂载为具名卷，真实磁盘而非 tmpfs）
docker compose up --build

# 或本地
pip install -r requirements.txt
EGRESS_A_CAPACITY=100 EGRESS_B_CAPACITY=50 \
SPOOL_DIR=/var/lib/vxlan-drill/spool \
uvicorn app.main:app --port 8000
```

打开 <http://127.0.0.1:8000/docs>。

启动参数（环境变量）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `EGRESS_A_CAPACITY` / `EGRESS_B_CAPACITY` | 100 / 100 | **两个出口各自的待发帧数上限**，满了拒绝入队 |
| `SPOOL_DIR` | 系统临时目录下 `vxlan-drill-spool` | 承接积压的本地临时盘目录；启动时创建、干净停止时整体删除 |
| `RECEIVER_A_PORT` / `RECEIVER_B_PORT` | 4789 / 4790 | 两个本地 UDP 接收端端口 |
| `RECEIVER_HOST` | 0.0.0.0 | 接收端绑定地址 |
| `SEND_HOST` | 127.0.0.1 | 出口发送目标（本演练为本机） |
| `SEND_INTERVAL` | 0 | 每帧发送间隔（秒），便于观察暂停/积压 |
| `RECEIVED_BUFFER` | 5000 | 每个接收端保留的实收帧条数 |

## API 一览

| 方法/路径 | 作用 |
|---|---|
| `POST /api/bindings` | 按 VNI+目的 MAC 绑定或改绑出口；返回 `moved_pending`；容量不足 → 409 |
| `GET /api/bindings` | 查看绑定表 |
| `POST /api/frames` | 注入带编号的测试帧，正文落盘；出口满 → 409，写盘失败 → 507（整批拒绝、可重投） |
| `POST /api/egresses/{A\|B}/pause` / `resume` | 暂停/恢复任一出口 |
| `GET /api/egresses` | 两出口状态：上限、积压（排队/在途/预留分列）、暂停、已发数、**内存占用**、**各出口段字节**、各目的积压 |
| `GET /api/receivers/{A\|B}/frames` | 两个本地 UDP 接收端**实收**的 VXLAN 帧（VNI、双 MAC、序号、载荷） |
| `POST /api/receivers/reset` | 清空接收端计数与缓存 |
| `GET /api/spool` | 临时盘记账：按出口字节、未提交 `.part` 字节、高水位、配额、实际磁盘扫描值；内存预算用量 |
| `GET /api/overview` | 以上一切的汇总视图 |
| `POST /api/debug/spool-fault` | 演练钩子：武装/解除写盘故障（下一批写盘失败） |
| `POST /api/debug/read-gate/block` / `unblock` | 演练钩子：按出口阻塞/放行读盘，用于复现"读盘途中改绑" |
| `POST /api/debug/slow-write` | 演练钩子：放慢每个写盘分块，放大在途窗口 |

### 演练示例（curl）

```bash
# 绑定 (VNI 100, MAC1) 到 A，暂停 A，注入 8 帧积压（正文落盘）
curl -X POST localhost:8000/api/bindings -H 'content-type: application/json' \
     -d '{"vni":100,"dst_mac":"00:00:00:00:00:11","egress":"A"}'
curl -X POST localhost:8000/api/egresses/A/pause
curl -X POST localhost:8000/api/frames -H 'content-type: application/json' \
     -d '{"vni":100,"dst_mac":"00:00:00:00:00:11","count":8}'

# 改绑到 B：8 帧积压整体转走（不碰盘上正文），B 按序发出
curl -X POST localhost:8000/api/bindings -H 'content-type: application/json' \
     -d '{"vni":100,"dst_mac":"00:00:00:00:00:11","egress":"B"}'
# → {"moved_pending": 8, ...}

# 查看 B 接收端实收帧
curl 'localhost:8000/api/receivers/B/frames?limit=20'
```

## 测试与实测

```bash
pip install -r requirements-dev.txt
pytest                 # 22 个用例（原 10 个 + 落盘/配额/内存/故障/读盘改绑 12 个）
scripts/demo.py        # 对运行中的服务做 6 组实测（含改绑、容量、落盘、507 重投、读盘改绑）
```

## 已知限制（未完成项）

- 纯内存绑定表 + 本地临时盘段文件，进程重启后绑定与队列丢失；段文件在干净停止时
  整体清理，无跨重启恢复、无鉴权。
- 接收端与转发面同进程同主机（本机演练）；未模拟真实网络中的丢包/乱序/分片。
- 仅实现 VXLAN 数据面封装（RFC 7348 头部），无控制面（EVPN/组播/ARP 学习）。
- 磁盘配额按**最坏帧长**预留；实际段文件按真实字节计量，`GET /api/spool` 同时
  给出账面值与目录扫描实际值便于核对。
- 若盘上段文件在运行中被外部删除，读盘失败计入该出口 `read_errors` 并跳过该帧
  （不破坏恰好一次语义中的"不重复"，但该帧不会重发）。
- 接收端缓存有上限（`RECEIVED_BUFFER`），溢出后只保留最近 N 条。
