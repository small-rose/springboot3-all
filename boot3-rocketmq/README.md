# boot3-rocketmq 应用案例

基于 **Spring Boot 3.5.16 + rocketmq-spring-boot-starter 2.3.3 + RocketMQ Client 5.3.1**（Java 17）的消息模式实战示例，与 `boot3-pulsar` / `boot3-kafka` 同一 Boot 基线。覆盖 **18 个已落地案例**（A 层基础消息模型 5 个 + B 层 RocketMQ 特有机制 13 个），C 层 4 个进阶案例仅提供详细实现步骤、不落代码。

> 本模块采用 **v4 remoting 协议直连 Broker**（`rocketmq-spring-boot-starter`），这是案例覆盖最全的路线。v5 gRPC Proxy 路线见第九节。
>
> 模块统一使用 `OrderEvent`（Java 17 record + JSON）为主消息体，并额外提供 `PaymentEvent`、`DelayEnvelope`、`ReplyEvent` 三种差异化消息体。

---

## 一、完整规划

### 1.1 组件版本

所有第三方依赖版本由 `pom.xml` 显式声明（Spring Boot 官方 BOM **不管理** RocketMQ）。

| 组件 | 版本 | 来源 / 说明 |
|------|------|-------------|
| JDK | Java 17 | `pom.xml` 的 `<java.version>17</java.version>` |
| Spring Boot | 3.5.16 | parent `spring-boot-starter-parent` |
| `rocketmq-spring-boot-starter` | **2.3.3** | v4 remoting 路线最新兼容版，官方明确同时支持 Boot 2.x / 3.x；2.3.0 为首个兼容版但较旧 |
| `rocketmq-client`（传递依赖） | 5.3.1 | `rocketmq-spring-boot-parent 2.3.3` 的 `rocketmq.version` |
| RocketMQ Broker（外部服务） | 5.x | 本模块按 5.3.1 验证；4.9+ 也可运行大部分案例（任意秒级延迟需 5.x） |
| Spring Boot Starter Web / Actuator / Validation | 3.5.16 | REST 入口 / 指标 / 参数校验 |
| Jackson | Boot 3.5.16 管理版本 | record 原生序列化 |
| Lombok | Boot 3.5.16 管理版本 | 日志与样板代码 |
| spring-boot-starter-test | 3.5.16 | 离线 MockMvc + Mockito 测试 |

**版本选型说明**（为什么是 2.3.3 而不是 2.3.0）：
- 2.3.0 的 parent 基于 Boot 2.7.18 编译，虽是首个兼容 Boot 3 的版本，但 2.3.3 修复了 Boot 3.x 下的自动配置兼容问题，是 v4 路线的最佳搭配；
- 经字节码核对，2.3.3 的自动配置类无 `javax/jakarta` 冲突引用；编译实测 `BUILD SUCCESS`；
- v5 gRPC 路线（`rocketmq-v5-client-spring-boot-starter 2.3.5`）需额外 Proxy 层，仅在 README 进阶章节说明。

**端口约定**：应用 HTTP `8084`（与 8081/8082/8083 错开）、NameServer `9876`、Broker remoting `10911`、Dashboard `8080`。

### 1.2 目录结构

```
boot3-rocketmq/
├── README.md                          # 本文档：规划全文 + 18 场景详解 + C 层步骤 + 实测
├── pom.xml                            # Boot 3.5.16 + starter 2.3.3（显式版本）
├── docs/rocketmq/
│   ├── docker-compose.yml             # RocketMQ 5.3.1 NameServer + Broker + Dashboard（仅提供，未执行）
│   ├── broker.conf                    # Broker 配置：SQL92 / 轨迹 / 死信 / 事务回查开关
│   ├── init-topics.sh                 # mqadmin 建全部 Topic（含队列数）
│   └── test-api.sh                    # 真实 Broker 下 18 案例全量触发脚本
└── src/
    ├── main/java/com/small/rose/boot3rocketmq/
    │   ├── Boot3RocketMqApplication.java    # 启动类（@EnableScheduling）
    │   ├── common/
    │   │   ├── TopicConstants.java          # 全部 Topic / Group / Tag 常量
    │   │   └── MessageKeys.java             # traceId / KEYS / SQL92 属性 Key
    │   ├── config/
    │   │   ├── RocketMQProducerConfig.java  # 生产端配置自检
    │   │   ├── RocketMQConsumerConfig.java  # 消费端配置自检
    │   │   └── RocketMQTransactionConfig.java # 事务专用模板（独立 group）
    │   ├── dto/
    │   │   ├── OrderEvent.java              # 订单事件（主消息体，record）
    │   │   ├── PaymentEvent.java            # 支付事件（差异化）
    │   │   ├── DelayEnvelope.java           # 延迟信封
    │   │   └── ReplyEvent.java              # 请求-响应应答体
    │   ├── producer/
    │   │   ├── SimpleProducer.java          # 同步/异步/单向/Tag/SQL92属性
    │   │   ├── OrderlyProducer.java         # syncSendOrderly + 队列选择
    │   │   ├── DelayProducer.java           # delayLevel / 任意秒级延迟
    │   │   ├── TransactionProducer.java     # sendMessageInTransaction
    │   │   ├── BatchProducer.java           # syncSend(Collection)
    │   │   ├── FilterProducer.java          # Tag + SQL92 用户属性
    │   │   └── ReplyProducer.java           # sendAndReceive
    │   ├── listener/
    │   │   └── OrderTransactionListener.java # 本地事务执行 + Broker 回查
    │   ├── consumer/
    │   │   ├── p2p/OneToOneConsumer.java、OneWayConsumer.java
    │   │   ├── broadcast/FanoutConsumerA/B/C.java
    │   │   ├── competing/CompetingWorkerA/B.java
    │   │   ├── ordered/OrderlyConsumer.java
    │   │   ├── delay/DelayConsumer.java
    │   │   ├── global/GlobalOrderConsumer.java
    │   │   ├── filter/TagFilterConsumer.java、Sql92FilterConsumer.java
    │   │   ├── batch/BatchConsumer.java
    │   │   ├── retry/RetryConsumer.java、DeadLetterConsumer.java、RedeliverControlConsumer.java
    │   │   ├── pull/PullConsumer.java
    │   │   ├── reply/ReplyConsumer.java
    │   │   └── trace/TraceConsumer.java
    │   └── controller/DemoController.java   # 18 个案例统一 REST 触发入口
    ├── main/resources/application.yaml      # 端口 8084、NameServer、生产/消费默认配置
    └── test/java/com/small/rose/boot3rocketmq/Boot3RocketMqOfflineTest.java
                                             # 离线 MockMvc + Mockito 测试（无需 Broker）
```

主源码共 **38 个 Java 文件**：1 启动类 + 2 常量 + 3 配置 + 4 DTO + 7 生产者 + 1 事务监听器 + 19 消费者 + 1 控制器；另有 4 个 docs 文件与 1 个测试类。

### 1.3 案例分层清单

**A 层 · 基础消息模型（5 个，与 Kafka/Pulsar 对照）**

| # | 场景 | Topic | 关键机制 | 生产者 → 消费者 |
|---|------|-------|----------|-----------------|
| 1 | 点对点 | `order-p2p`（4 队列） | 单 group 集群消费，1 实例 | `SimpleProducer` → `OneToOneConsumer` |
| 2 | 广播扇出 | `order-fanout` | 同 group + BROADCASTING，3 实例各收全量 | `SimpleProducer` → `FanoutConsumerA/B/C` |
| 3 | 竞争消费 | `order-m2m` | 同 group + CLUSTERING，消息分摊 | `SimpleProducer` → `CompetingWorkerA/B` |
| 4 | 按 key 保序 | `order-ordered`（8 队列） | `syncSendOrderly` + `MessageListenerOrderly` | `OrderlyProducer` → `OrderlyConsumer` |
| 5 | 原生延迟 | `order-delay` | `syncSendDelayTimeSeconds` / `delayLevel` | `DelayProducer` → `DelayConsumer` |

**B 层 · RocketMQ 特有机制（13 个，核心增量）**

| # | 场景 | Topic | 关键机制 |
|---|------|-------|----------|
| 6 | 事务半消息 + 回查 | `order-txn` | `sendMessageInTransaction` + `RocketMQLocalTransactionListener`（COMMIT/ROLLBACK/UNKNOWN） |
| 7 | Tag 过滤 | `order-filter-tag` | destination `topic:Tag` + `selectorExpression` |
| 8 | SQL92 属性过滤 | `order-filter-sql` | 用户属性 BigDecimal + `selectorType=SQL92` |
| 9 | 全局顺序 | `order-global`（1 队列） | 单队列 + ORDERLY |
| 10 | 批量收发 | `order-batch` | `syncSend(Collection)` + 泛型 `RocketMQListener<List<T>>` |
| 11 | 单向发送 | `order-oneway` | `sendOneWay`，无确认无重试 |
| 12 | 请求-响应 | `order-reply` | `sendAndReceive` + `RocketMQReplyListener` |
| 13 | 重试与死信 | `order-retry` | `maxReconsumeTimes=3` + `%RETRY%` / `%DLQ%` |
| 14 | 重投控制 | `order-pull` | `delayLevelWhenNextConsume=3`（10s 退避） |
| 15 | Pull 拉取消费 | `order-pull` | `DefaultLitePullConsumer.poll()` 主动拉取 |
| 16 | 消息轨迹 / Header 透传 | `order-p2p` | `enableMsgTrace` + `traceId` Header |
| 17 | ACL 权限 | 配置级 | `access-key` / `secret-key` / `access-channel` |
| 18 | 消息压缩 | `order-p2p` | `compress-message-body-threshold=4096`（4KB） |

**C 层 · 进阶（4 个，本模块未实现，第九节给出详细步骤）**
- 案例 19：**RocketMQ Streams 实时计数聚合**（对标 Kafka Streams）
- 案例 20：**Schema Registry + Avro**（字段演进兼容）
- 案例 21：**Redis / DB 幂等消费去重**（结合本地事务表）
- 案例 22：**v5 gRPC Proxy 路线**（协议升级，换 starter + 新客户端 API）

> 注：规划阶段列了 3 个 C 层案例（Streams / Avro / 幂等），实现文档时补充了第 4 个「v5 gRPC Proxy 路线」作为协议升级参考。

### 1.4 已确认的实施决策

| 决策项 | 结论 |
|--------|------|
| 案例范围 | A+B 全做 18 个；C 层只写实现步骤、不落代码 |
| 客户端路线 | v4 remoting 直连 Broker（`rocketmq-spring-boot-starter 2.3.3`） |
| starter 版本 | 最佳搭配 2.3.3（本地 2.3.0 亦可运行，但 2.3.3 为最新兼容版） |
| 延迟方案 | RocketMQ 原生延迟（无需定时转发，区别于 Kafka 模块） |
| 消息体 | `OrderEvent` 主消息体 + 3 种差异化消息体 |
| 测试深度 | 离线 MockMvc + Mockito 测试（已运行）+ 真实 Broker 触发脚本（用户提供） |
| Broker 部署 | `docker-compose.yml` 仅提供，不执行 |

---

## 二、前置准备

### 2.1 启动 Broker（可选，未执行）

```bash
# 用户自行搭建真实 Broker，或选用提供的 compose 文件（本模块未执行）
cd docs/rocketmq
docker compose -f docker-compose.yml up -d
```

`broker.conf` 已开启：`enablePropertyFilter=true`（场景 8）、`traceTopicEnable=true`（场景 16）、`enableDLQ=true`（场景 13）、`transactionCheckInterval=60000`（场景 6）。

### 2.2 初始化 Topic（可选）

```bash
ROCKETMQ_HOME=/path/to/rocketmq NAMESRV=127.0.0.1:9876 \
  bash docs/rocketmq/init-topics.sh
```

脚本创建全部 14 个业务 Topic：`order-global` 固定 1 队列（全局顺序），`order-ordered` 8 队列，其余 4 队列。`%RETRY%` / `%DLQ%` Topic 由 Broker 自动创建。

### 2.3 应用配置要点（`application.yaml`）

- `server.port: 8084`：与 8081/8082/8083 错开
- `rocketmq.name-server: 127.0.0.1:9876`：NameServer 地址
- `rocketmq.producer.group: gid-order-producer`：通用生产者组；事务另有专用组 `gid-order-txn-producer`
- `send-message-timeout: 5000` + `retry-times-when-send-failed: 2`：同步发送可靠性
- `compress-message-body-threshold: 4096`：超 4KB 自动压缩（场景 18）
- ACL 场景 17：`rocketmq.consumer.access-key` / `secret-key`（未开 ACL 时留空）

---

## 三、REST 接口一览

控制器：`controller/DemoController.java`，基础路径 `/api/rocketmq`

| 接口 | 参数 | 对应场景 |
|------|------|----------|
| `GET /health` | — | 健康检查（无需 Broker） |
| `POST /p2p` | `name`、`async` | 1 点对点（同步/异步） |
| `POST /fanout` | `name` | 2 广播扇出 |
| `POST /m2m` | `count` | 3 竞争消费 |
| `POST /ordered` | `key`、`count` | 4 按 key 保序 |
| `POST /delay` | `seconds` | 5 原生延迟 |
| `POST /txn` | `fail` | 6 事务（提交/回滚） |
| `POST /filter/tag` | `tag` | 7 Tag 过滤 |
| `POST /filter/sql` | `vip`、`amount` | 8 SQL92 过滤 |
| `POST /global` | `count` | 9 全局顺序 |
| `POST /batch` | `count` | 10 批量收发 |
| `POST /oneway` | `name` | 11 单向发送 |
| `POST /reply` | — | 12 请求-响应 |
| `POST /retry` | `dlq` | 13 重试/死信 |
| `POST /redeliver` | `fail` | 14 重投控制 |
| `POST /pull` | `name` | 15 Pull 拉取 |
| `POST /trace` | `name` | 16 轨迹/Header |
| `POST /compress` | — | 18 大消息压缩 |

---

## 四、场景详解

### 场景 1：点对点（1:1）

**业务语义**：一条订单只由一个固定消费者处理，例如账务流水串行入账。
**拓扑**：`SimpleProducer.syncSend → order-p2p → 单 group 单实例（CLUSTERING）`
**代码**：`producer/SimpleProducer.java`、`consumer/p2p/OneToOneConsumer.java`
**触发**：`POST /p2p?async=true` 切换异步发送
**预期**：`[P2P 消费者] 收到订单: orderId=...`；异步发送有独立回调日志

---

### 场景 2：广播扇出（1:N）

**业务语义**：订单创建后同时通知风控、积分、物流三个系统，每个系统都要收到全量。
**拓扑**：`SimpleProducer → order-fanout → gid-fanout（BROADCASTING）→ A/B/C`
**代码**：`consumer/broadcast/FanoutConsumerA/B/C.java`
**触发**：`POST /fanout`
**预期**：三个消费者各打印一次，内容相同
> 对比：Kafka 扇出靠「不同 group」；RocketMQ 广播靠「同 group + BROADCASTING」。

---

### 场景 3：竞争消费（N:N）

**业务语义**：多个 worker 平摊处理订单，横向扩容。
**拓扑**：`SimpleProducer → order-m2m → gid-m2m（CLUSTERING）→ Worker A/B`
**代码**：`consumer/competing/CompetingWorkerA/B.java`
**触发**：`POST /m2m?count=5`
**预期**：A/B 日志交替出现，每条消息只被一个 worker 消费
> 注意：消费者数量超过队列数时，多余消费者空闲。

---

### 场景 4：按 key 保序

**业务语义**：同一订单的状态变更必须按顺序处理，不同订单可并行。
**拓扑**：`OrderlyProducer.syncSendOrderly(hashKey=orderId) → order-ordered（8 队列）→ ORDERLY 消费`
**代码**：`producer/OrderlyProducer.java`、`consumer/ordered/OrderlyConsumer.java`
**触发**：`POST /ordered?key=order-key-123&count=5`
**预期**：相同 key 的消息按发送顺序打印，落同一 queueId

---

### 场景 5：延迟消息（原生）

**业务语义**：订单 10 秒未支付自动关单。
**拓扑**：`DelayProducer.syncSendDelayTimeSeconds → order-delay → DelayConsumer`
**代码**：`producer/DelayProducer.java`、`consumer/delay/DelayConsumer.java`
**触发**：`POST /delay?seconds=10`
**预期**：约 10 秒后才出现 `[延迟消费者]` 日志，打印投递偏差毫秒数
> RocketMQ 原生支持延迟，无需像 Kafka 那样做定时转发。

---

### 场景 6：事务半消息 + 回查

**业务语义**：订单创建与消息投递的原子性（收+发一致）。
**拓扑**：`TransactionProducer.sendMessageInTransaction → 半消息（消费者不可见）→ 本地事务 → COMMIT/ROLLBACK；UNKNOWN 时 Broker 回查`
**代码**：`producer/TransactionProducer.java`、`listener/OrderTransactionListener.java`、`config/RocketMQTransactionConfig.java`
**触发**：`POST /txn`（提交）、`POST /txn?fail=true`（回滚，orderId 带 `-fail` 后缀）
**方案**：两阶段提交——半消息发送成功 → 执行本地事务 → 事务监听器返回状态；状态未知时 Broker 定时回查
**预期**：提交的消息被消费；回滚的消息对消费者不可见
> 本例用内存 `ConcurrentHashMap` 模拟本地事务状态（教学简化），生产环境必须换 DB 事务表（见第九节）。

---

### 场景 7：Tag 过滤

**业务语义**：下游只关心 CREATED/PAID 状态订单。
**拓扑**：`FilterProducer.sendWithTag(topic:Tag) → order-filter-tag → TagFilterConsumer（selectorExpression）`
**代码**：`producer/FilterProducer.java`、`consumer/filter/TagFilterConsumer.java`
**触发**：`POST /filter/tag?tag=CREATED`
**预期**：只有匹配 Tag 的消息被消费（Broker 端过滤，节省网络传输）

---

### 场景 8：SQL92 属性过滤

**业务语义**：只消费大额 VIP 订单（`amount > 100 AND vip = true`）。
**拓扑**：`FilterProducer.sendWithSqlProperties（用户属性） → order-filter-sql → Sql92FilterConsumer`
**代码**：`producer/FilterProducer.java`、`consumer/filter/Sql92FilterConsumer.java`
**触发**：`POST /filter/sql?vip=true&amount=200.00`
**预期**：VIP 大额订单被消费；改 `vip=false` 后无消费日志
> 前提：Broker 开启 `enablePropertyFilter=true`。

---

### 场景 9：全局顺序

**业务语义**：账务流水要求整个 Topic 严格有序。
**拓扑**：`OrderlyProducer(hashKey=GLOBAL) → order-global（1 队列）→ GlobalOrderConsumer（ORDERLY）`
**代码**：`consumer/global/GlobalOrderConsumer.java`
**触发**：`POST /global?count=5`
**预期**：单队列单线程严格按序打印
> 吞吐受限，优先用场景 4 的分区顺序。

---

### 场景 10：批量收发

**业务语义**：批量导入订单，降低网络往返。
**拓扑**：`BatchProducer.syncSend(Collection) → order-batch → BatchConsumer(List<OrderEvent>)`
**代码**：`producer/BatchProducer.java`、`consumer/batch/BatchConsumer.java`
**触发**：`POST /batch?count=5`
**预期**：消费者一次收到 5 条并打印订单号列表
> 任一条失败会导致整批重投，业务需幂等。

---

### 场景 11：单向发送

**业务语义**：日志/埋点，允许丢失、不关心发送结果。
**拓扑**：`SimpleProducer.sendOneWay → order-oneway → OneWayConsumer`
**代码**：`producer/SimpleProducer.java`、`consumer/p2p/OneWayConsumer.java`
**触发**：`POST /oneway`
**预期**：接口立即返回、无 msgId；消费者仍能收到消息

---

### 场景 12：请求-响应

**业务语义**：订单创建后同步调用库存服务确认结果。
**拓扑**：`ReplyProducer.sendAndReceive → order-reply → ReplyConsumer（RocketMQReplyListener）→ 回写 reply-topic`
**代码**：`producer/ReplyProducer.java`、`consumer/reply/ReplyConsumer.java`
**触发**：`POST /reply`
**预期**：接口返回 `code=200, 处理成功`
> 同步 RPC 语义会阻塞线程，timeout=5s。

---

### 场景 13：重试与死信

**业务语义**：消费失败自动重试，耗尽后进入死信队列人工处理。
**拓扑**：`SimpleProducer → order-retry → RetryConsumer（maxReconsumeTimes=3）→ %RETRY% → %DLQ%gid-retry → DeadLetterConsumer`
**代码**：`consumer/retry/RetryConsumer.java`、`DeadLetterConsumer.java`
**触发**：`POST /retry`（成功）、`POST /retry?dlq=true`（失败，orderId 带 `-dlq`）
**预期**：失败消息重试 3 次后由 `[死信消费者]` 打印

---

### 场景 14：重投控制

**业务语义**：下游临时不可用，拉长重试间隔。
**拓扑**：`SimpleProducer → order-pull → RedeliverControlConsumer（delayLevelWhenNextConsume=3）`
**代码**：`consumer/retry/RedeliverControlConsumer.java`
**触发**：`POST /redeliver?fail=true`
**预期**：失败后按档位 3（10s）延迟重投

---

### 场景 15：Pull 拉取消费

**业务语义**：批量/流处理场景，客户端主动控制拉取节奏。
**拓扑**：`SimpleProducer → order-pull → PullConsumer（DefaultLitePullConsumer.poll）`
**代码**：`consumer/pull/PullConsumer.java`
**触发**：`POST /pull`
**预期**：后台 Pull 线程打印拉取到的订单（与 Push 监听器对照）
> Pull 模式需手动管理消费进度；本例简化不提交 offset。

---

### 场景 16：消息轨迹 / Header 透传

**业务语义**：按 traceId 串联生产与消费日志。
**拓扑**：`SimpleProducer（setHeader traceId） → order-p2p → TraceConsumer（enableMsgTrace）`
**代码**：`consumer/trace/TraceConsumer.java`
**触发**：`POST /trace`
**预期**：`[轨迹消费者] 收到订单: traceId=...`
> 前提：Broker 开启 `traceTopicEnable=true`。

---

### 场景 17：ACL 权限

**业务语义**：生产环境 Broker 开启鉴权后，客户端需携带 access-key/secret-key。
**代码**：`application.yaml` 的 `rocketmq.consumer.access-key` / `secret-key`、`docker-compose.yml` 与 broker.conf
**触发**：配置级能力，修改 yaml 后重启应用即可
**预期**：未开 ACL 时留空（否则鉴权失败）；开启后监听器用注解的 `accessKey`/`secretKey` 覆盖全局值

---

### 场景 18：消息压缩

**业务语义**：大消息体自动压缩，节省带宽与存储。
**代码**：`application.yaml` 的 `compress-message-body-threshold: 4096`、`producer/SimpleProducer.java`
**触发**：`POST /compress`（生成远超 4KB 的消息体）
**预期**：大消息成功发送；可在 Broker 端观察消息体被压缩

---

## 五、运行与验证

```bash
# 1. 启动 Broker（用户自建或 docker compose，本模块未执行）
# 2. 建 Topic
ROCKETMQ_HOME=/path/to/rocketmq bash docs/rocketmq/init-topics.sh

# 3. 启动应用（端口 8084）
mvn -f pom.xml spring-boot:run

# 4. 触发全部 18 个案例（真实 Broker）
bash docs/rocketmq/test-api.sh

# 或单独触发某个场景
curl -X POST 'http://localhost:8084/api/rocketmq/delay?seconds=10'
```

---

## 六、注意事项（踩坑提示）

1. **starter 版本必须显式声明**：Boot 3.5.16 的 BOM 不管理 RocketMQ；2.3.3 是 v4 路线兼容 Boot 3 的最佳版本。
2. **事务 group 必须独立**：`gid-order-txn-producer` 不能与通用 `gid-order-producer` 混用，否则 Broker 报组冲突。
3. **广播模型不支持重试**：场景 2 的 BROADCASTING 消费失败不会重投，需业务补偿。
4. **全局顺序 = 单队列**：场景 9 的 `order-global` 必须只建 1 个队列，否则退化为分区顺序。
5. **SQL92 需 Broker 开关**：`enablePropertyFilter=true` 未开启时，消费者启动即报错。
6. **死信 Topic 依赖自动创建**：`%DLQ%gid-retry` 由 Broker 在首次死信时创建；监听它的消费组必须与原组不同（`gid-dlq-handler`）。
7. **顺序消费失败会阻塞队列**：ORDERLY 模式下异常不会跳过消息，需谨慎处理。
8. **请求-响应超时**：`sendAndReceive` timeout=5s，大于应答端处理耗时才有结果。
9. **Type API 差异**：2.3.3 的 `sendAndReceive` 第三参是 `java.lang.reflect.Type`，传 `ReplyEvent.class` 即可，不要用 Jackson 的 `TypeReference`（它未实现 `Type`）。
10. **RocketMQTemplate 无参构造**：自定义事务模板时需 `new RocketMQTemplate()` + `setProducer()`，2.3.3 没有带参构造器。
11. **内存事务状态仅用于教学**：`OrderTransactionListener` 用 ConcurrentHashMap 模拟状态，进程重启后丢失；生产必须换 DB 事务表。

---

## 七、实测结果（2026-12-06，离线 MockMvc + Mockito）

### 7.1 测试命令与摘要

```bash
mvn -Dmaven.repo.local=D:/Apache/localRepository test
# Tests run: 2, Failures: 0, Errors: 0, BUILD SUCCESS（约 14 秒）
```

测试类用 `@WebMvcTest(DemoController.class)` + `@MockBean` 替换全部 Producer，不启动 RocketMQ 监听器容器、不连接 NameServer，因此**完全离线可运行**。

### 7.2 接口响应实测表

| # | 接口 | 实际响应（摘录） | 状态 |
|---|------|------------------|------|
| 0 | `GET /health` | `OK: boot3-rocketmq 18 个案例接口就绪` | 200 |
| 1 | `POST /p2p` | `OK: 同步发送成功 ORD-6522A17D msgId=MOCK-MSG-...` | 200 |
| 1b | `POST /p2p?async=true` | `OK: 异步发送已提交 ORD-948541C2` | 200 |
| 2 | `POST /fanout` | `OK: 扇出消息已发送 ORD-78756658 msgId=MOCK-MSG-...` | 200 |
| 3 | `POST /m2m?count=3` | `OK: 已发送 3 条竞争消费消息` | 200 |
| 4 | `POST /ordered?key=order-key-123&count=3` | `OK: 已按 key=order-key-123 顺序发送 3 条` | 200 |
| 5 | `POST /delay?seconds=2` | `OK: 延迟 2s 消息已发送 msgId=MOCK-MSG-...` | 200 |
| 6 | `POST /txn`（含 `fail=true`） | `OK: 事务消息已发送 orderId=... state=COMMIT_MESSAGE` | 200 |
| 7 | `POST /filter/tag` | `OK: Tag=CREATED 消息已发送 ...` | 200 |
| 8 | `POST /filter/sql` | `OK: SQL92 消息已发送 vip=true amount=200.00 ...` | 200 |
| 9 | `POST /global` | `OK: 已向单队列 Topic 顺序发送 3 条` | 200 |
| 10 | `POST /batch?count=5` | `OK: 批量发送 5 条 msgId=MOCK-MSG-...` | 200 |
| 11 | `POST /oneway` | `OK: 单向消息已发出（无确认）` | 200 |
| 12 | `POST /reply` | `OK: 收到应答 code=200, MOCK 处理成功` | 200 |
| 13 | `POST /retry`（含 `dlq=true`） | `OK: 重试场景消息已发送 orderId=...` | 200 |
| 14 | `POST /redeliver?fail=true` | `OK: 重投控制消息已发送 orderId=...-retry` | 200 |
| 15 | `POST /pull` | `OK: Pull 场景消息已发送 ...` | 200 |
| 16 | `POST /trace` | `OK: 轨迹消息已发送 ...` | 200 |
| 18 | `POST /compress` | `OK: 大消息已发送（触发自动压缩）...` | 200 |

共 21 次请求全部 200，MockMvc `andDo(print())` 打印了完整请求/响应报文。

### 7.3 真实 Broker 验证

用户提供真实 Broker 后，执行 `bash docs/rocketmq/test-api.sh`，按控制台消费者日志核对各场景（核对点见脚本末尾提示）。本模块未连接外部 Broker 做实测。

---

## 八、与 Kafka / Pulsar 模块的对照

| 维度 | boot3-pulsar | boot3-kafka | boot3-rocketmq |
|------|--------------|-------------|----------------|
| 端口 | 8081 | 8083 | 8084 |
| 延迟消息 | `deliverAfter`（需开启命名空间） | 延迟 Topic + 定时转发 | 原生 delayLevel / 秒级延迟 |
| 扇出实现 | 多订阅名 Exclusive | 不同 consumer group | 同 group + BROADCASTING |
| 顺序保证 | Key_Shared 订阅 | 分区 + key 路由 | syncSendOrderly + ORDERLY |
| 事务 | 容器级 / 手动本地事务 | Kafka 事务 + read_committed | 半消息 + 回查两阶段 |
| 特有机制 | 死信策略 + 退避 | 幂等/seek/assign/请求响应 | Tag/SQL92 过滤、事务回查、Pull、轨迹 |
| 测试方式 | 手动 curl | Embedded Kafka + MockMvc | 离线 MockMvc + Mockito + 真实 Broker 脚本 |

---

## 九、C 层进阶案例详细实现步骤（未落地，供扩展）

### 案例 19：RocketMQ Streams 实时计数聚合

**目标**：类似 Kafka Streams，对流转中的订单事件按商品维度实时计数。

**步骤**：
1. 加依赖：`org.apache.rocketmq:rocketmq-streams:1.0.0`（或对应版本）。
2. 建 Source：`RocketMQSource.of("127.0.0.1:9876", "order-count-input", "gid-streams")`。
3. 定义流拓扑：
   ```java
   StreamBuilder builder = new StreamBuilder();
   builder.stream("order-count-input")
          .groupBy((k, v) -> 商品字段)
          .count()
          .toStream()
          .to("order-count-output");
   ```
4. 用 `RocketMQStreams.start(builder.build())` 启动，需独立 JVM（Streams 实例不与应用共用 group）。
5. 验证：向 input Topic 发订单，消费 output Topic 看计数结果。

**注意**：RocketMQ Streams 生态成熟度低于 Kafka Streams；生产评估需谨慎。

---

### 案例 20：Schema Registry + Avro

**目标**：消息体带 schema 演进能力（兼容字段增删）。

**步骤**：
1. 部署 Confluent Schema Registry（或用 Apollo/自研 schema 中心）。
2. 加依赖：`io.confluent:kafka-avro-serializer`（仅借用 Avro serializer）+ `org.apache.avro:avro`。
3. 定义 `.avsc` schema，用 `avro-maven-plugin` 生成 Java 类。
4. 生产者：序列化为 `magic byte(0) + schemaId(4B) + avro payload`，注入 RocketMQ 消息体。
5. 消费者：按 schemaId 从 Registry 拉取 schema 反序列化。
6. 验证：先发 v1 schema 消息，再演进到 v2（加 nullable 字段），消费者应兼容读取。

**注意**：RocketMQ 无原生 Schema Registry 集成，需自行在序列化层实现；相比 Kafka 原生支持成本更高。

---

### 案例 21：Redis / DB 幂等消费去重

**目标**：解决重试/重平衡导致的重复消费。

**步骤（Redis 方案）**：
1. 加依赖：`spring-boot-starter-data-redis`。
2. 消费前用 `orderId` 作为 key 执行 `SETNX dedup:{orderId} 1 EX 86400`。
3. 设置成功才处理业务；失败说明已处理过，直接 ack 跳过。
4. 业务处理失败时删除 key，允许重试。
5. 验证：重复发送同一 orderId 两次，消费者日志只出现一次业务处理。

**步骤（DB 方案，推荐）**：
1. 建去重表 `t_consume_dedup(order_id VARCHAR(64) PRIMARY KEY, status, created_at)`。
2. 消费前 `INSERT ... ON DUPLICATE KEY UPDATE` 抢占处理权；影响行数=1 才处理。
3. 业务处理与去重记录在同一本地事务提交（保证原子性）。
4. 结合场景 6 的事务回查：本地事务表同时承担「事务状态」与「去重」两个职责。

**注意**：Redis 方案需处理「业务成功但删 key 失败」的一致性；DB 方案更稳但有存储成本。

---

### 案例 22：v5 gRPC Proxy 路线（协议升级）

**目标**：从 v4 remoting 切换到 v5 gRPC Proxy，使用新客户端 API。

**步骤**：
1. 部署 RocketMQ 5.x Proxy（`apache/rocketmq:5.3.1` 的 `mqproxy` 组件）。
2. 换依赖：`org.apache.rocketmq:rocketmq-v5-client-spring-boot-starter:2.3.5`（替代 2.3.3）。
3. 配置：`rocketmq.proxy-address=127.0.0.1:8081`（gRPC 端口）。
4. 生产者改用 `Producer`（新 API）：`producer.send(new MessageBuilder(...))`。
5. 消费者改用 `PushConsumer` / `SimpleConsumer`（轻量拉取），监听器注解相应调整。
6. 验证：同一套业务 Topic 在新 API 下收发正常；对比 v4 的延迟与吞吐。

**注意**：v5 路线适合云原生/多语言场景，但 `rocketmq-spring` 新版 starter 的案例生态少于 v4；本模块保持 v4 以获得最全案例覆盖。
