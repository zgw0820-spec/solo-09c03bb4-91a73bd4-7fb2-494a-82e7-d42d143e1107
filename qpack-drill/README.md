# QPACK 动态表阻塞演练（FastAPI + pylsqpack）

内网制品网关准备启用 HTTP/3 前的本地演练页：用 **FastAPI** 提供网页与 API，
用 **pylsqpack 1.1.3（ls-qpack）真实完成 QPACK 编解码**，在同一条模拟 QPACK
连接上发送「两组带重复长头的下载响应」和「不依赖动态表的清单响应」，可分别
扣住/放行**编码流**与**解码反馈流**，并按「编码端已收到的确认」计算潜在阻塞流、
强制执行每轮的阻塞流上限。

本版新增值班场景能力：**编码流闸门扣住、队列积压时，不必发完整个队列**——在
网页上选一条仍在等待表项的下载，只下发编码流队首到「刚好能解开该流」的**最短
字节前缀**，用 pylsqpack 在**原连接**上续解；其他依赖已满足的流也照常续解，
而编码流闸门全程保持扣住，剩余字节留队，下次按需发送或普通放行都从断点继续、
不重发前缀。

打开页面（Docker Compose 启动后）：<http://localhost:8080/>

---

## 1. 演练结论（本仓库样例的实测数字）

固定批次（`app/samples.py`，每轮/每上限都用同一批，共 8 条响应）：

| 流 | stream id | 内容 | 原始头字段 | 实测头块 | 实测表更新（编码流） |
|---|---|---|---:|---:|---:|
| A1 下载（A 组长头首次出现） | 1 | 10 个重复长头 | 774 B | **559 B**（自包含字面量块） | 0 B |
| A2 下载（A 组重复 #2） | 3 | 同上 | 774 B | **12 B**（动态引用块） | **548 B**（9 条插入指令） |
| A3 下载（A 组重复 #3） | 5 | 同上 | 774 B | **12 B** | 0 B（复用表项） |
| A4 下载（A 组重复 #4） | 7 | 同上 | 774 B | **12 B** | 0 B |
| B1 下载（B 组签名长头首次出现） | 11 | 7 个签名/透明日志长头 | 472 B | **334 B**（自包含字面量块） | 0 B |
| B2 下载（B 组重复 #2） | 13 | 同上 | 472 B | **9 B**（动态引用块） | **326 B**（独立第二组插入指令） |
| B3 下载（B 组重复 #3） | 15 | 同上 | 472 B | **9 B** | 0 B |
| M 清单 | 17 | 4 个短头（静态表可解） | 76 B | **10 B** | 0 B |

- 批次原始头字段合计 **4588 B**；模拟 HTTP/1.x 头线（`name: value\r\n`）合计 **4848 B**。
- 上限 `cap ≥ 1`、通道最终放行并跑完后，QPACK 实际线字节 =
  头块 **957 B** + 表更新 **874 B**（A 组 548 + B 组 326）+ 容量设置 **3 B**
  （`3f e1 1f` = Set Capacity 4096）+ 反馈 **5 B**（5 条动态流的 Section Ack
  `83 85 87 8d 8f`）= **1839 B**。
- 相对原始头字段节省 **2749 B / 59.9%**；相对 HTTP/1.x 头线节省 **3009 B / 62.1%**。
  表更新是连接级一次性成本：A2、B2 各自支付建表字节后，同组后续重复长头每条
  只需个位数字节的引用块。
- `cap = 0` 时，pylsqpack/ls-qpack 按 `blocked_streams=0` 设置把响应写成自包含
  字面量块（头块合计 **3248 B**），没有任何流阻塞；QPACK 合计 4125 B，仅靠
  Huffman 省 **10.1%**——直观说明上限如何改变编码策略。

### 内置的「两组表更新合在同一待发块」样例

A 组与 B 组是两套互不重叠的长头。ls-qpack 对 A2 编码时在编码流插入 A 组表项、
对 B2 编码时再插入**独立的 B 组表项**；当编码流闸门扣住时，这两段插入指令
（连同队首的 Set Capacity 通告）在队列中**首尾相邻，构成同一个待发块**
（实测 3 + 548 + 326 = **877 B**）。按需续送 A2 时只送前 **551 B**
（Set Capacity 3 B + A 组 548 B），B 组的 326 B 原样留队。

### 两种扣住剧本（页面按钮与 `/api/compare` 均可复现）

**A. 扣住编码流（默认引导剧本，cap=2）**

1. 建轮时编码流闸门扣住（容量通告 + A2 的 548 B 表更新排在队列里），反馈放行。
2. 单步/自动推进：A1、B1 自包含块与 M 清单立即解码（中段解码序 `[A1, B1, M]`）。
3. A2、A3 的 12 B 引用块到达接收端，`Decoder.feed_header` 真实抛出
   `pylsqpack.StreamBlocked`——缺动态表项，两条流进入阻塞；此时潜在阻塞计数 2/2。
4. A4 是第三条 A 组动态依赖流，编码端按已收确认计算 `2 ≥ cap(2)`，**在编码端
   排队（`wait_cap`），不编码发送**；B2、B3 排在其后同样等待。
5. 放行编码流：`feed_encoder` 处理排队字节并返回解除阻塞的流 id，`resume_header`
   续解，头逐一核对一致；产生的 ACK 经放行的反馈流即时回到编码端，计数下降；
   再推进即编码/发送其余流并解码。

cap 矩阵（中段观察，后端 `GET /api/compare` 实跑）：

| cap | 接收端阻塞流（扣编码流段） | 编码端因上限排队 | 峰值潜在阻塞 |
|---:|---|---|---:|
| 0 | 无 | 无 | 0 |
| 1 | A2 | A3、A4、B2、B3 | 1 |
| 2 | A2、A3 | A4、B2、B3 | 2 |
| 3 | A2、A3、A4 | B2、B3 | 3 |
| 4 | A2、A3、A4、B2 | B3 | 4 |

**B. 扣住解码反馈（cap=2，编码流放行）**

接收端在编码流畅通时直接解出 A1/A2/A3/B1/M（无接收端阻塞），但 A2/A3 的两个
Section Ack（`83`、`85`，共 2 B）被扣在反馈闸门；编码端只按送达的确认记账，
潜在阻塞仍为 2/2，于是 A4、B2、B3 被上限挡在编码端。放行反馈后 ACK 送达
`Encoder.feed_decoder` 并被本引擎解析记账，计数归零，后续流接续。

### 按需前缀续送（本版核心，cap=4 演示最直观）

cap=4、编码流扣住时中段有 4 条阻塞流（A2/A3/A4/B2），待发块 877 B 同时含两组
表更新。值班员的操作序列：

1. 网页「按需续送」下拉只列出**仍处于 `blocked`** 的下载；选 A2（stream 3）。
2. 后端用一次性的 oracle 解码器**重放整条连接**（已下发历史 + 所有已发送头块 +
   候选前缀），在指令边界上二分实测出解开 A2 的**最短前缀** = 551 B，然后只把
   这 551 B（2 次 `feed_encoder`：Set Capacity 块 + A 组表更新块）送入**同一个**
   pylsqpack 解码器。
3. pylsqpack 报告 `[3, 5, 7]` 解除阻塞，A2/A3/A4 在原连接上 `resume_header`
   续解并核对一致；B2 仍阻塞（它要的 B 组表项在留队的 326 B 里）。**编码流闸门
   依旧扣住**。
4. 若反馈闸门也扣住，续解产生的 ACK 继续排队，编码端 `potential_blocked`
   不下降、`wait_cap` 名额**不提前释放**。
5. 再对 B2 做一次按需续送：从上次偏移继续送 326 B（**不重发**前 551 B），B2 续解。
6. 此后普通放行编码流：队列已空，无字节重发；调度器跑完 B3，整轮 8 条全部核对一致。

若所选流已不在阻塞态（已解码/等名额/不存在），接口返回 `reselect=true`、
**不调用解码器、不发任何字节**，页面提示重选。

---

## 2. 运行

### Docker Compose（推荐，任务指定方式）

```bash
cd qpack-drill
docker compose up --build
# 浏览器打开 http://localhost:8080
# 停止：docker compose down
```

`Dockerfile` 基于 `python:3.12-slim`，安装固定版本依赖；pylsqpack 1.1.3 提供
`cp310-abi3-manylinux_x86_64` 预编译 wheel，镜像构建不需要编译器。
Compose 带 `/api/health` 健康检查，端口映射 `8080:8080`。

### 本地虚拟环境（无 Docker 时）

```bash
cd qpack-drill
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8080
# 打开 http://127.0.0.1:8080
```

### 自测

```bash
cd qpack-drill
.venv/bin/python -m unittest discover -s tests -v   # 29 个用例
# 或：.venv/bin/pip install -r requirements-dev.txt && pytest -q
node --check app/static/app.js
```

测试覆盖：反馈指令向量解析、线格式解析器与真实 `StreamBlocked` 预言机在
5 个 cap × 8 个样例全部产物上一致、两种剧本的中段/终态时序与字节数、cap=0
字面量回退、任意闸门切换下的上限不变量、**按需前缀的最短性/不重发/重选零字节/
反馈扣住不释放名额/半截指令后缀重组**，以及经 FastAPI TestClient 的完整 HTTP 流程。

---

## 3. 页面功能

- **上限选择**：0–4 分段按钮，每轮可设；「开始新一轮」用同一批样例重建连接。
- **两个独立闸门**：编码流、解码反馈各自的「扣住/放行」按钮，即时调用
  `POST /api/sessions/{id}/gate`；闸门卡片显示队列块数/**剩余字节**与每个排队
  chunk（部分下发的块显示 `已发/总数`）。
- **⚡ 按需续送面板**：下拉只列仍阻塞的下载；按钮调用
  `POST /api/sessions/{id}/prefix`；面板实时显示**本次实际送入解码器的次数
  （feed_encoder 调用数）与字节数、编码流剩余字节数、本次续解的流、累计按需
  续送次数/字节**；重选请求明确提示且零字节。
- **推进方式**：「单步推进」、「自动跑完」、「🎬 引导演示」（剧本含一次按需
  前缀续送再放行，带旁白）、「停止」。
- **流卡片**：每条流显示阶段徽标（待发送/编码端等名额/已发送/接收端阻塞/已解码）、
  原始字节、头块字节、表更新字节、反馈字节、解码顺序号、响应头逐一核对结果；
  展开可见解出的头与样例值对照表、头块/编码流/反馈的完整 hex、QPACK 结构。
- **字节面板**：原始字段 vs 头块/表更新/反馈的条形对比、节省比例、各通道已下发
  字节，以及按需续送 feed 次数/字节与编码流剩余字节。
- **事件时间线**：带 tick/耗时与通道着色的完整日志（含「按需续送」通道）。
- **跨上限对比表**：`/api/compare` 用同一引擎无头实跑 0–4 上限 × 两种剧本，
  展示字节拆分、节省率、接收端阻塞流、编码端排队流、中段与最终解码顺序、核对结果；
  每行可「用此上限开一轮」跳到交互式复现。
- `/api/manifest` 返回与清单响应 `content-length: 409` 完全一致的真实 JSON 清单体。

## 4. HTTP API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/health` | 版本与编解码器信息 |
| GET | `/api/samples` | 固定批次定义与字节基数 |
| GET | `/api/manifest` | 清单 JSON 本体（对应 M 的 content-length） |
| POST | `/api/sessions` | 建轮 `{cap, hold_encoder, hold_feedback, table_capacity}` |
| GET | `/api/sessions/{id}` | 完整快照（流、chunk、事件、统计、prefix_ops） |
| POST | `/api/sessions/{id}/gate` | `{channel: "encoder"\|"feedback", held: bool}` |
| POST | `/api/sessions/{id}/prefix` | **按需前缀续送** `{stream_id}`，返回 `{prefix_result, session}` |
| POST | `/api/sessions/{id}/step` | 推进一个调度迭代 |
| POST | `/api/sessions/{id}/run` | 推进到 idle/done |
| GET | `/api/compare?caps=0,1,2,3,4&script=encoder_hold\|feedback_hold\|both` | 跨上限无头对比 |
| GET | `/`、`/static/*` | 演练页与静态资源 |

`prefix_result` 关键字段：`reselect`（需重选且零字节）、`sent`、`fed_bytes`
（本次实际送入解码器字节）、`decoder_calls`（本次 feed_encoder 次数）、
`remaining_bytes`（操作后编码流剩余字节）、`resumed_sids` / `resumed_ids`
（本次实际续解的流）、`reason`。

## 5. 实现结构与关键设计

```
qpack-drill/
├── app/
│   ├── main.py          # FastAPI 路由、会话注册表、静态页、/prefix 端点
│   ├── qpack_engine.py  # Session：双闸门、调度器、ACK 记账、按需前缀 oracle、快照/事件
│   ├── qpack_wire.py    # 只读 QPACK 线格式解析（反馈指令/头块/编码流）+ 静态表
│   ├── samples.py       # 固定样例批次（A 组 4 条 + B 组 3 条下载 + M 清单 + 清单 JSON）
│   ├── scenarios.py     # 无头剧本与跨上限对比（页面对比表/测试共用）
│   └── static/          # index.html / styles.css / app.js（原生 JS，无构建）
├── tests/               # 29 个 unittest 用例
├── Dockerfile / docker-compose.yml / .dockerignore
└── requirements.txt / requirements-dev.txt
```

- **真实编解码边界**：所有头块与表更新字节都来自 `Encoder.encode`
  （返回 `(encoder_stream_data, header_block)`）；所有解出的头都来自
  `Decoder.feed_header` / `feed_encoder` + `resume_header`。引擎不伪造任何
  QPACK 字节或解码结果。
- **阻塞是真实的**：编码流被扣住时，引用动态表的块在接收端真实触发
  `pylsqpack.StreamBlocked` 并进入 pylsqpack 的 pending 块队列；放行后由
  `feed_encoder` 返回解除阻塞的流 id，再 `resume_header` 完成解码。
- **按需前缀的最短性由真实解码器实测**：`_oracle_minimal_prefix` 对每个指令
  边界候选，用一次性 `pylsqpack.Decoder` 重放「已下发编码流历史 + 全部已发送
  头块 + 候选前缀」，以 `resume_header` 是否成功判定，取最小可行边界；并有
  全量回放基线兜底（处理历史前缀在指令中间截断、后缀块无解析对齐的情况）。
  ls-qpack 会自行缓冲半截指令，因此切在指令中间不会报错、但也不可能提前解阻塞。
- **部分下发记账与不重发**：每个编码流 `Chunk` 维护 `sent_bytes`；队列字节按
  `remaining_bytes` 统计，普通放行 `_pump_encoder` 与按需续送都从该偏移切出
  下一段。测试断言整轮 `encoder_delivered_bytes == 实际产生的编码流字节`，
  即任何序列下都无重复投递。
- **闸门与名额解耦**：前缀续送只调用 `feed_encoder`/`resume_header`，绝不改变
  闸门状态；反馈仍扣住时 ACK 留在反馈队列，`potential_blocked` 不下降，
  `wait_cap` 流不会被提前放行（有专门测试锁定）。
- **上限记账（演练控制器，可见、可测）**：引擎解析送达编码端的反馈中的
  Section Acknowledgment，维护 `dynamic_sent - acked_sids` 作为
  `potential_blocked`；调度器在放行一条「预期动态依赖」的重复流前检查
  `potential < cap`，否则置为 `wait_cap`。round cap 同时如实接入
  `Decoder(capacity, cap)` 与 `Encoder.apply_settings(capacity, cap)`。
- **字节口径**：`raw_field_bytes = Σ(name+value)`；`raw_http1_wire_bytes`
  另加每字段 `": "` 与 `\r\n` 共 4 B；QPACK 侧分别统计头块、表更新、容量设置与
  反馈字节，均可在页面按流/按通道核对。

## 6. 自测与实测环境说明

已在当前环境完成：

- `pytest -q`：**29/29 通过**（Python 3.11 + pylsqpack 1.1.3 + FastAPI 0.165.1，
  依赖装在独立 target 目录，未污染系统 Python）。
- 用锁定依赖启动真实 `uvicorn app.main:app`（即 Dockerfile 的 CMD），curl 验证
  `/`、`/static/*`、`/api/health`、`/api/samples`、`/api/manifest`、`/api/compare`
  均 200；并经真实 HTTP 走完「建轮(cap=4) → run 到 4 流阻塞 → 重选零字节 →
  前缀送 551B 续解 A2/A3/A4 → 前缀送 326B 续解 B2 → 放行零重发 → 整轮 verified」
  与「双闸门扣住下前缀续送不释放名额」两条完整链路。
- `node --check app/static/app.js` 通过。

**未完成 / 环境限制（如实说明）**：

1. 当前环境**没有 Docker CLI 与守护进程**，因此未能实际执行
   `docker compose up --build` 与容器内验证。Compose 与 Dockerfile 沿用基线标准
   写法、未改坏，依赖版本与本地实测一致、pylsqpack 为 abi3 manylinux wheel；
   在有 Docker 的机器上执行第 2 节命令即可启动。
2. 环境无浏览器引擎，未做真实浏览器截图/点击自动化；前端行为由 API 契约测试、
   `node --check` 语法检查与真实 uvicorn 下的静态资源/接口冒烟覆盖。
3. 演练是**协议语义级本地仿真**（闸门为应用层队列，字节经真实 pylsqpack
   编解码），不包含真实 QUIC/HTTP/3 网络栈、丢包/乱序与时延；闸门的扣住/
   放行等价于对 QPACK 控制流的人为延迟/扣留，足以演示阻塞机理、按需前缀与接续过程。
