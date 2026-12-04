# boot3-kafka 应用案例

基于 **Spring Boot 3.5.16 + Spring Kafka 3.3.16 + Kafka Clients 3.9.2**（Java 17）的消息模式实战示例，与 `boot3-pulsar` 同一 Boot 基线。覆盖 **16 个已落地案例**（A 层基础消息模型 5 个 + B 层 Kafka 特有机制 11 个），C 层 3 个进阶案例仅提供详细实现步骤、不落代码。

> 本模块统一使用 `OrderEvent`（Java 17 record + JSON）为主消息体，并额外提供 `PaymentEvent`（支付）、`DelayEnvelope`（延迟信封）、`ReplyEvent`（应答）三种差异化消息体，演示一个 Kafka 集群承载多类型消息。

---

## 一、完整规划（实施前确认的版本）

### 1.1 目录结构规划（已按此实现）

```
boot3-kafka/
├── README.md                          # 案例总文档（含规划全文 + 实测结果）
├── pom.xml                            # Boot 3.5.16 + spring-kafka 3.3.16
├── .gitignore / .gitattributes / mvnw* / .mvn/   # 与 boot3-pulsar 骨架一致
├── docs/kafka/
│   ├── docker-compose.yml             # Kafka 3.9.2 KRaft 单节点 + Kafka UI（仅提供，未执行）
│   └── init-topics.sh                 # kafka-topics.sh 建全部 Topic（分区/副本）
└── src/
    ├── main/java/com/small/rose/boot3kafka/
    │   ├── Boot3KafkaApplication.java
    │   ├── common/
    │   │   ├── TopicConstants.java      # Topic / Group / Header 常量集中定义
    │   │   └── MessageHeaders.java      # traceId / source Header 键
    │   ├── config/
    │   │   ├── KafkaProducerConfig.java # 默认 / 事务 / 请求响应三模板
    │   │   ├── KafkaConsumerConfig.java # 多容器工厂：批量 / 手动 ack / 批量监听 / 重平衡 / 应答
    │   │   ├── KafkaTopicConfig.java    # NewTopic Bean 自动补建 Topic
    │   │   ├── KafkaErrorHandlerConfig.java # 重试策略说明占位（声明式注解实现）
    │   │   └── KafkaListenerConfig.java # Header 链路日志工具 Bean
    │   ├── dto/
    │   │   ├── OrderEvent.java          # 订单事件（统一消息体）
    │   │   ├── PaymentEvent.java        # 支付事件（差异化消息体）
    │   │   ├── DelayEnvelope.java       # 延迟投递信封
    │   │   └── ReplyEvent.java          # 请求-响应应答体
    │   ├── producer/
    │   │   ├── SimpleProducer.java      # 同步/异步回调/幂等/Header/支付消息
    │   │   ├── PartitionProducer.java   # 指定分区 + key 路由
    │   │   ├── OrderedProducer.java     # 按 key 保序
    │   │   ├── BatchProducer.java       # 批量发送
    │   │   ├── DelayProducer.java       # 延迟消息入 delay Topic
    │   │   ├── TransactionalProducer.java # 事务提交 / 回滚
    │   │   └── ReplyProducer.java       # ReplyingKafkaTemplate 请求-响应
    │   ├── consumer/
    │   │   ├── p2p/OneToOneConsumer.java
    │   │   ├── fanout/FanoutConsumerA/B/C.java
    │   │   ├── competing/CompetingWorkerA/B.java
    │   │   ├── ordered/KeyPartitionedConsumer.java、PartitionConsumer.java
    │   │   ├── batch/BatchConsumer.java
    │   │   ├── delay/DelayScheduler.java、DelayTargetConsumer.java
    │   │   ├── txn/TxnConsumer.java
    │   │   ├── idempotent/IdempotentConsumer.java
    │   │   ├── retry/RetryConsumer.java
    │   │   ├── manual/ManualAckConsumer.java
    │   │   ├── seek/SeekConsumer.java
    │   │   ├── assign/AssignConsumer.java
    │   │   ├── reply/ReplyConsumer.java
    │   │   └── trace/HeaderTraceConsumer.java
    │   └── controller/DemoController.java    # 16 个案例统一 REST 触发入口
    ├── main/resources/application.yaml       # 端口 8083
    └── test/java/com/small/rose/boot3kafka/Boot3KafkaApplicationTests.java
```

### 1.2 案例分层全景

```
DemoController（统一 REST 触发）
        │
        ├── 生产者族：基础发送 / 路由保序 / 可靠性增强（幂等·事务·延迟）
        │
        ▼
Kafka cluster（Topic / 分区 / offset / 事务日志）
        │
        ▼
消费者族：基础模型（点对点·扇出·竞争）/ 顺序批量 / 可靠性（重试·DLT·手动 ack）/ 进阶（seek·assign·事务·reply）
```

### 1.3 案例清单（A+B 已实现，C 仅规划）

**A 层 · 基础消息模型（5 个，对标 Pulsar）**

| # | 场景 | Topic | 关键机制 | 生产者 → 消费者 |
|---|------|-------|----------|-----------------|
| 1 | 点对点 | `order-p2p`（1 分区） | 单 group 单实例，分区内有序 | `SimpleProducer` → `OneToOneConsumer` |
| 2 | 扇出 | `order-fanout` | 3 个独立 group，各收全量 | `SimpleProducer` → `FanoutConsumerA/B/C` |
| 3 | 竞争消费 | `order-m2m`（6 分区） | 同 group 2 实例分摊 + 重平衡监听 | `SimpleProducer` → `CompetingWorkerA/B` |
| 4 | 按 key 保序 | `order-ordered`（12 分区） | 同 key 固定分区，分区内有序 | `OrderedProducer` → `KeyPartitionedConsumer` |
| 5 | 延迟消息 | `order-delay` → `order-delay-target` | 延迟 Topic + 内存优先队列 + `@Scheduled` 转发 | `DelayProducer` → `DelayScheduler` → `DelayTargetConsumer` |

**B 层 · Kafka 特有机制（11 个）**

| # | 场景 | Topic | 关键机制 | 代码位置 |
|---|------|-------|----------|----------|
| 6 | 指定分区路由 | `order-partition`（4 分区） | `ProducerRecord` 指定 partition | `PartitionProducer` / `PartitionConsumer` |
| 7 | 批量发送与消费 | `order-batch`（2 分区） | `linger.ms`/`batch.size` + batch listener | `BatchProducer` / `BatchConsumer` |
| 8 | 事务消息 | `order-txn-in/out` | `executeInTransaction` + `read_committed` | `TransactionalProducer` / `TxnConsumer` |
| 9 | 幂等生产者 | `order-idempotent` | `enable.idempotence=true` + `acks=all` | `SimpleProducer.sendIdempotent` |
| 10 | 重试与死信 | `order-retry` | `@RetryableTopic` 4 次尝试 + `-dlt` | `RetryConsumer` |
| 11 | 手动提交 offset | `order-manual` | `MANUAL_IMMEDIATE` + `acknowledge()` | `ManualAckConsumer` |
| 12 | offset 回溯 + 手动分配 | `order-seek` / `order-m2m` | `ConsumerSeekAware` + `@TopicPartition` | `SeekConsumer` / `AssignConsumer` |
| 13 | 请求-响应 | `order-reply` → `order-reply-target` | `ReplyingKafkaTemplate` + `@SendTo` | `ReplyProducer` / `ReplyConsumer` |
| 14 | Header 链路透传 | 复用各 Topic | `traceId` / `source` 自定义 Header | `SimpleProducer.sendWithHeaders` / `HeaderTraceConsumer` |
| 15 | 重平衡监听 | `order-m2m` | `ConsumerRebalanceListener` 打印分区分配 | `KafkaConsumerConfig` / `CompetingWorkerA/B` |
| 16 | 拦截器埋点 | 全局 | `RecordInterceptor` 打印 topic/partition/offset/traceId | `KafkaConsumerConfig` |

**C 层 · 可选进阶（3 个，本模块未实现，实现步骤见第九节）**

| # | 场景 | 额外要求 |
|---|------|----------|
| 17 | Kafka Streams 实时计数聚合 | `kafka-streams` 依赖 + `StreamsConfig` |
| 18 | Schema Registry + Avro | Confluent 依赖 + Docker 增加 Schema Registry |
| 19 | Redis / DB 幂等消费去重 | Redis 或 MySQL 去重表 |

### 1.4 已确认的实施决策

| 决策项 | 结论 |
|--------|------|
| 案例范围 | A+B 全做（16 个），C 层仅写实现步骤 |
| Kafka 部署 | 只提供 `docker-compose.yml`，本轮未执行；测试用 Embedded Kafka |
| 延迟消息 | 延迟 Topic + 定时转发（第三方替代方案见场景 5） |
| 消息体 | `OrderEvent` 为主，另加 `PaymentEvent` / `DelayEnvelope` / `ReplyEvent` 展示差异化 |
| 测试深度 | Embedded Kafka + MockMvc 真实收发实测，结果写入第八节 |

---

## 二、前置准备

### 2.1 启动 Kafka（可选，未执行）

```bash
# 仅提供脚本，本模块实测使用 Embedded Kafka，无需执行此步
docker compose -f docs/kafka/docker-compose.yml up -d
# Kafka: localhost:9092   Kafka UI: http://localhost:8084
```

`docker-compose.yml` 使用 KRaft 模式（无需 ZooKeeper），单副本配置 + 事务状态日志副本数 1，满足本地事务演示需求。

### 2.2 初始化 Topic（可选）

应用启动时 `KafkaTopicConfig` 的 `NewTopic` Bean 会自动补建全部 Topic；生产环境建议关闭自动建 Topic，改为执行：

```bash
BOOTSTRAP=localhost:9092 bash docs/kafka/init-topics.sh
```

### 2.3 应用配置要点（`application.yaml`）

- `server.port: 8083`：与 Pulsar（8081）、JTA Atomikos（8082）错开
- `bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}`：测试时由 `@EmbeddedKafka` 自动覆盖
- Producer：`acks=all`、`enable.idempotence=true`、LZ4 压缩、`linger.ms=10`
- Consumer：`auto.offset.reset=earliest`、`enable-auto-commit=false`、`isolation.level=read_committed`
- 反序列化：`JsonDeserializer` + `spring.json.trusted.packages=com.small.rose.boot3kafka.dto`
- 测试隔离：`spring-kafka-test` 提供进程内 Broker，不占用 9092，也不执行 docker-compose

---

## 三、REST 接口一览

基础路径 `http://localhost:8083/api/kafka`

| 接口 | 案例 | 参数 |
|------|------|------|
| `GET /health` | 健康检查 | 无 |
| `POST /p2p` | 1 点对点 | `name`, `amount` |
| `POST /payment` | 差异化消息体 | `orderId`, `channel`, `amount` |
| `POST /fanout` | 2 扇出 | `name` |
| `POST /m2m` | 3 竞争消费 | `count` |
| `POST /ordered` | 4 按 key 保序 | `key`, `count` |
| `POST /delay` | 5 延迟消息 | `seconds` |
| `POST /partition` | 6 指定分区 | `partition` |
| `POST /batch` | 7 批量 | `count` |
| `POST /txn/commit` | 8 事务提交 | 无 |
| `POST /txn/rollback` | 8 事务回滚 | 无 |
| `POST /idempotent` | 9 幂等 | `key` |
| `POST /retry` | 10 重试+DLT | `status=FAIL` 触发失败 |
| `POST /manual` | 11 手动 ack | 无 |
| `POST /seek` | 12 offset 回溯 | 无 |
| `POST /reply` | 13 请求-响应 | 无 |
| `POST /headers` | 14 Header 透传 | `traceId` |

> 15/16（重平衡、拦截器）为全局基础设施能力，发送 `/m2m`、`/fanout` 等任意消息即可在控制台观察日志。

---

## 四、场景详解

### 场景 1：点对点（1:1）
- **语义**：一个分区、一个消费者组单实例，消息只被消费一次；分区内 offset 严格递增
- **代码**：`SimpleProducer.sendAndWait` → `OneToOneConsumer`
- **触发**：`curl -X POST 'http://localhost:8083/api/kafka/p2p?name=order-1'`
- **预期**：`[点对点消费者] key=order-1 partition=0 offset=0 ...`

### 场景 2：扇出（1:N）
- **语义**：三个消费者使用不同 group（`group-fanout-a/b/c`），各自独立维护 offset，每条消息被三个消费者各收一次
- **代码**：`SimpleProducer` → `FanoutConsumerA/B/C`
- **触发**：`POST /api/kafka/fanout?name=msg-1`
- **预期**：三个消费者日志各打印一次同一订单号

### 场景 3：竞争消费（N:N）
- **语义**：两个消费者共用 `group-competing`，`order-m2m` 6 个分区在实例间分摊；同一分区只归一个消费者
- **代码**：`CompetingWorkerA/B`（`containerFactory = rebalanceKafkaListenerContainerFactory`）
- **触发**：`POST /api/kafka/m2m?count=5`
- **预期**：`[重平衡] 分配分区: [order-m2m-0, order-m2m-1, order-m2m-2]` 与 `[3,4,5]`，两个 worker 各消费不同分区

### 场景 4：按 key 保序
- **语义**：`order-ordered` 12 分区，同一 `orderKey` 经默认分区器固定落到同一分区，分区内消息严格有序
- **代码**：`OrderedProducer` → `KeyPartitionedConsumer`
- **触发**：`POST /api/kafka/ordered?key=KEY-A&count=3`
- **预期**：三条消息 partition 相同，offset 0/1/2 递增
- **注意**：Kafka 只保证**分区内**有序，全局有序只能靠单分区（吞吐下降）

### 场景 5：延迟消息（延迟 Topic + 定时转发）
- **语义**：Kafka 无原生延迟队列（不同于 Pulsar `deliverAfter`），示例采用「延迟 Topic + 内存优先队列 + `@Scheduled` 每秒扫描」
- **流程**：`DelayProducer` 把 `DelayEnvelope`（含 `deliverAt` / 目标 Topic / payload）写入 `order-delay` → `DelayScheduler` 监听入队 → 到期转发到 `order-delay-target` → `DelayTargetConsumer` 打印
- **触发**：`POST /api/kafka/delay?seconds=3`
- **预期**：收到时间比发送时间晚约 3 秒
- **限制与第三方替代**：内存队列进程重启丢失，生产环境请替换为：
  1. **Redis ZSET**：score = `deliverAt`，定时 `ZRANGEBYSCORE` 取出到期项转发（推荐，持久化 + 分布式）
  2. **数据库延迟表**：`deliver_at` 索引 + 定时扫描，事务一致性好
  3. **RocketMQ 延迟消息**：原生支持 18 个延迟等级
  4. **Pulsar `deliverAfter`**：参见同项目 `boot3-pulsar` 模块

### 场景 6：指定分区路由
- **语义**：直接用 `kafkaTemplate.send(topic, partition, key, value)` 绕过分区器
- **触发**：`POST /api/kafka/partition?partition=2`
- **预期**：响应 `指定分区=2 实际分区=2`；`PartitionConsumer` 打印 partition=2

### 场景 7：批量发送与批量消费
- **语义**：Producer 端 `linger.ms=10` + `batch.size=16384` 聚合；Consumer 端 `batchKafkaListenerContainerFactory` 开启 `setBatchListener(true)`，一次回调收到 `List<OrderEvent>`
- **触发**：`POST /api/kafka/batch?count=5`
- **预期**：`[批量消费者] 本批 5 条: ...`
- **注意**：批量模式下单条消息失败会影响整批 ack，需谨慎设计错误处理器

### 场景 8：事务消息
- **语义**：`transactionalKafkaTemplate.executeInTransaction()` 内向 in/out 两个 Topic 发送，提交原子生效；消费者 `isolation.level=read_committed` 只读已提交消息
- **触发**：`POST /api/kafka/txn/commit` / `POST /api/kafka/txn/rollback`
- **预期**：提交时两个 Topic 各收到一条；回滚时两者均无可见消息
- **注意**：`transactional.id` 前缀在 `KafkaProducerConfig` 单独设置，未放全局配以免所有监听器被纳入事务

### 场景 9：幂等生产者
- **语义**：`enable.idempotence=true` + `acks=all` 保证网络重试不产生重复消息（PID + sequence number）
- **触发**：`POST /api/kafka/idempotent?key=IDEM-KEY`
- **预期**：同一 key 连续发送 2 次，消费者累计收到 2 条（幂等只防传输重试重复，**不防业务重复调用**）
- **注意**：业务级去重仍需下游按 `orderId` 幂等，见 C 层案例 19 实现步骤

### 场景 10：重试与死信
- **语义**：`@RetryableTopic(attempts="4", backoff=@Backoff(delay=1000, multiplier=2), dltTopicSuffix="-dlt")` 自动建 `order-retry-retry-N` 与 `order-retry-dlt`
- **触发**：`POST /api/kafka/retry?status=FAIL`
- **预期**：消费者连续抛异常 4 次后，消息进入 DLT，`RetryConsumer.consumeDlt` 打印最终失败订单
- **注意**：非阻塞重试（不影响同分区其它消息）与阻塞重试（DefaultErrorHandler）适用场景不同

### 场景 11：手动提交 offset
- **语义**：`MANUAL_IMMEDIATE` 模式下业务代码调用 `acknowledgment.acknowledge()` 后才提交
- **触发**：`POST /api/kafka/manual`
- **预期**：`[手动ack消费者] 开始处理 → 已提交 offset`
- **注意**：处理成功再 ack 是「至少一次」语义；崩溃窗口可能重复消费，需业务幂等

### 场景 12：offset 回溯 + 手动分区分配
- **语义**：`SeekConsumer` 实现 `ConsumerSeekAware`，分区分配后 `seekToBeginning`；`AssignConsumer` 用 `@TopicPartition` 固定消费 `order-m2m` 的 0 号分区（不参与 group）
- **触发**：`POST /api/kafka/seek`
- **预期**：`[回溯消费者] 已 seek 到最早 offset` → 从头消费；`[手动分配消费者] 固定消费 partition=0`

### 场景 13：请求-响应
- **语义**：`ReplyingKafkaTemplate.sendAndReceive()` 自动带 `CORRELATION_ID` / `REPLY_TOPIC` Header；服务端 `@SendTo` 按 Header 回写 `ReplyEvent`
- **触发**：`POST /api/kafka/reply`
- **预期**：响应含 `code=200 message=订单已受理`
- **注意**：correlationId 是二进制随机值，日志里显示为乱码属正常现象，不参与业务解析

### 场景 14：Header 链路透传
- **语义**：生产端添加 `traceId` / `source` Header，消费端从 `ConsumerRecord.headers()` 读取
- **触发**：`POST /api/kafka/headers?traceId=mock-trace-001`
- **预期**：响应 `traceId=mock-trace-001 partition=0 offset=1`；`HeaderTraceConsumer` 打印对应 Header
- **注意**：`HeaderTraceConsumer` 使用独立 group 从头消费 `order-fanout`，会先看到历史无 Header 消息，按 offset 定位新消息

### 场景 15：重平衡监听
- **语义**：`ConsumerRebalanceListener` 在分区撤销/分配时回调，打印分区归属变化
- **触发**：启动/停止消费者实例，或发送 `POST /api/kafka/m2m`
- **预期**：`[重平衡] 分配分区: [...]`

### 场景 16：拦截器埋点
- **语义**：默认容器工厂设置 `RecordInterceptor`，每条消息消费前打印 topic / partition / offset / traceId
- **触发**：任意发送消息接口
- **预期**：`[拦截器] topic=order-p2p partition=0 offset=0 traceId=-`

---

## 五、差异化消息体

| DTO | 字段 | 用途 |
|-----|------|------|
| `OrderEvent` | orderId / productName / amount / status / createdAt | 统一订单消息体（Java 17 record） |
| `PaymentEvent` | paymentId / orderId / channel / amount / paidAt | 支付事件，与订单同 Topic（`order-p2p`）消费，验证多类型 JSON 反序列化 |
| `DelayEnvelope` | id / targetTopic / messageKey / payload / deliverAt | 延迟投递信封 |
| `ReplyEvent` | correlationId / code / message | 请求-响应应答 |

`JsonSerializer` 会在消息头写入 `__TypeId__`，`JsonDeserializer` 配合 `spring.json.trusted.packages` 自动还原具体类型，因此同一消费者（`OneToOneConsumer` 用 `Object` 接收）能同时处理 `OrderEvent` 与 `PaymentEvent`。

---

## 六、运行与验证

```bash
# 编译
TEMP=E:/wbtmp TMP=E:/wbtmp mvn -f pom.xml \
  -Dmaven.repo.local=D:/Apache/localRepository compile

# 自动化测试（Embedded Kafka，无需外部 Broker）
TEMP=E:/wbtmp TMP=E:/wbtmp mvn -f pom.xml \
  -Dmaven.repo.local=D:/Apache/localRepository test

# 如需真实外部 Broker（需自行启动 docker-compose）
TEMP=E:/wbtmp TMP=E:/wbtmp mvn -f pom.xml \
  -Dmaven.repo.local=D:/Apache/localRepository spring-boot:run
```

---

## 七、注意事项（踩坑提示）

1. **Kafka 无原生延迟**：场景 5 采用内存优先队列，仅适合演示；生产请改用 Redis ZSET / DB 延迟表 / RocketMQ。
2. **幂等 ≠ 业务去重**：`enable.idempotence` 只防网络重试重复，业务层仍需按 `orderId` 去重（见 C 层 19）。
3. **有序性边界**：按 key 保序只保证同一分区内有序；分区数变更会改变 key→partition 映射。
4. **事务隔离级别**：`read_committed` 对非事务消息同样可见，但会增加一点消费延迟。
5. **`@SendTo` 依赖 replyTemplate**：自定义容器工厂必须 `setReplyTemplate(kafkaTemplate)`，否则启动报 `a KafkaTemplate is required to support replies`。
6. **多 KafkaTemplate 注入歧义**：事务模板、请求响应模板与默认模板并存时，默认模板需标 `@Primary`。
7. **Embedded Kafka Topic 数**：不要在 `@EmbeddedKafka(topics=...)` 里一次建太多高分区 Topic（16×12 会超时）；交给 `NewTopic` Bean 建更稳。
8. **手动 ack 方法名**：Spring Kafka 3.3.x 是 `acknowledgment.acknowledge()`，不是 `ack()`。
9. **重试注解的 Backoff 包**：`@RetryableTopic(backoff = @Backoff(...))` 用的是 `org.springframework.retry.annotation.Backoff`。
10. **批量消费的 ack 粒度**：整批共用一次 ack，单条失败需自定义 ErrorHandler，否则可能丢消息。
11. **端口错开**：8083（Kafka）/ 8081（Pulsar）/ 8082（JTA）可同时启动；Kafka UI 为 8084。

---

## 八、实测结果（2026-12-04，Embedded Kafka + MockMvc）

测试类：`src/test/java/com/small/rose/boot3kafka/Boot3KafkaApplicationTests.java`

- `@EmbeddedKafka(partitions = 1, brokerProperties = {...})` 启动进程内真实 Broker（ZK 模式），**不执行 docker-compose、不占用 9092**
- `@AutoConfigureMockMvc` + `andDo(print())` 打印完整请求/响应，log 输出响应体
- 16 个案例接口全部返回 200，生产者真实发送、消费者真实消费

运行命令与结果：

```bash
TEMP=E:/wbtmp TMP=E:/wbtmp mvn -f pom.xml \
  -Dmaven.repo.local=D:/Apache/localRepository test
# Tests run: 3, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 32.53 s
# BUILD SUCCESS
```

### 8.1 接口响应实测表

| 接口 | 响应体（原文） | 状态 |
|------|----------------|------|
| `GET /health` | `OK: boot3-kafka 案例接口就绪` | 200 |
| `POST /p2p` | `OK: partition=0 offset=0` | 200 |
| `POST /payment` | `OK: partition=0 offset=1` | 200 |
| `POST /fanout` | `OK: partition=0 offset=0` | 200 |
| `POST /m2m` | `OK: 已发送 4 条竞争消费消息` | 200 |
| `POST /ordered` | `OK: 已发送 3 条同 key 消息，观察 partition 一致` | 200 |
| `POST /delay` | `OK: delayId=... 预计 2 秒后投递目标 Topic=order-delay-target` | 200 |
| `POST /partition` | `OK: 指定分区=2 实际分区=2 offset=0` | 200 |
| `POST /batch` | `OK: 已发送 5 条批量消息` | 200 |
| `POST /txn/commit` | `OK: 事务提交：order-txn-in / order-txn-out 各写入一条` | 200 |
| `POST /txn/rollback` | `OK: 事务回滚：order-txn-in / order-txn-out 均无可见消息` | 200 |
| `POST /idempotent` | `OK: 同一 key 连续发送 2 次` | 200 |
| `POST /retry` | `OK: partition=0 offset=0` | 200 |
| `POST /manual` | `OK: partition=0 offset=0` | 200 |
| `POST /seek` | `OK: partition=0 offset=0` | 200 |
| `POST /reply` | `OK: correlationId=... code=200 message=订单已受理: ...` | 200 |
| `POST /headers` | `OK: traceId=mock-trace-001 partition=0 offset=1` | 200 |

### 8.2 消费者真实运行日志（摘录）

```
[重平衡] 分配分区: [order-m2m-0, order-m2m-1, order-m2m-2]
[重平衡] 分配分区: [order-m2m-3, order-m2m-4, order-m2m-5]
[点对点消费者] key=mock-p2p partition=0 offset=0 ...
[点对点消费者] key=PAY-... body=PaymentEvent[paymentId=..., channel=ALIPAY, ...] (PaymentEvent)
[扇出消费者A/B/C] 收到订单: a395690a / mock-fanout          ← 同一消息被三个 group 各收一次
[竞争消费者A] partition=0/1 offset=0 ; [竞争消费者B] partition=3 offset=0  ← 分区分摊
[按key保序消费者] key=KEY-MOCK partition=8 offset=0 → offset=1 → offset=2  ← 同 key 同分区且有序
[分区观察消费者] key=... partition=2 offset=0
[批量消费者] 本批 5 条: ...
[事务消费者] topic=order-txn-in / order-txn-out 各一条（提交）；回滚后无可见消息
[幂等消费者] orderId=4dfc631c 累计收到 1 次 / 2 次
[延迟生产者] 预计 2 秒后投递 → [延迟调度] 入队 → [延迟转发] → [延迟目标消费者]
  事件时间=2026-12-04T17:17:37.889 当前时间=2026-12-04T17:17:40.467  ← 约 2.6 秒，延迟生效
[手动ack消费者] 开始处理 → 已提交 offset
[回溯消费者] 已 seek 到最早 offset: order-seek-0 → 收到: ... / seek-item
[手动分配消费者] 固定消费 partition=0 offset=0
[请求-响应] code=200 message=订单已受理
[链路透传消费者] traceId=mock-trace-001（按 offset=1 定位）
[拦截器] topic=order-p2p partition=0 offset=0 traceId=-      ← 全局埋点生效
```

**结论**：16 个案例在进程内真实 Kafka Broker 上完成发送/消费闭环，事务提交与回滚、扇出、分区分摊、按 key 保序、延迟投递、请求应答均符合预期；`mvn test` 全部通过。

---

## 九、C 层进阶案例详细实现步骤（未落地，供扩展）

### 案例 17：Kafka Streams 实时计数聚合

**目标**：消费 `order-*` 消息，按 `productName` 统计订单数，输出到 `order-count` Topic。

1. **加依赖**（pom.xml）：
   ```xml
   <dependency>
       <groupId>org.apache.kafka</groupId>
       <artifactId>kafka-streams</artifactId>
   </dependency>
   ```
2. **加配置**（application.yaml）：
   ```yaml
   spring:
     kafka:
       streams:
         application-id: boot3-kafka-streams-demo
         bootstrap-servers: localhost:9092
         properties:
           state.dir: ${java.io.tmpdir}/kafka-streams-state
   ```
   并在 `KafkaTopicConfig` 增加 `NewTopic topicCount()` → `order-count`（1 分区）。
3. **建 Streams DSL Bean**（新建 `streams/OrderCountStream.java`）：
   ```java
   @Bean
   public KafkaStreams kafkaStreams(StreamsConfig properties) {
       StreamsBuilder builder = new StreamsBuilder();
       builder.stream("order-p2p", Consumed.with(Serdes.String(), jsonSerde(OrderEvent.class)))
              .groupBy((key, value) -> value.productName())
              .count(Materialized.as("order-count-store"))
              .toStream()
              .to("order-count", Produced.with(Serdes.String(), Serdes.Long()));
       return new KafkaStreams(builder.build(), properties);
   }
   ```
   其中 `jsonSerde` 用 `JsonSerde<>(OrderEvent.class)`（来自 spring-kafka）。
4. **验证**：发送多条 `/api/kafka/p2p?name=ipad`，用 `kafka-console-consumer --topic order-count` 看到 `ipad -> N`。
5. **注意**：Streams 应用需独立 `application.id`；本地状态目录要可写；重启后从 changelog 恢复状态。

### 案例 18：Schema Registry + Avro

**目标**：用 Confluent Schema Registry 统一管理消息 schema，生产者注册 schema、消费者按 schema 演进反序列化。

1. **Docker 增加服务**（`docker-compose.yml`）：
   ```yaml
   schema-registry:
     image: confluentinc/cp-schema-registry:7.8.0
     depends_on: [kafka]
     ports: ["8081:8081"]
     environment:
       SCHEMA_REGISTRY_HOST_NAME: schema-registry
       SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: PLAINTEXT://kafka:9092
   ```
   > 注意端口 8081 与本项目 Pulsar 模块冲突，本地可改为 8085 并同步改 `schema.registry.url`。
2. **加依赖**：
   ```xml
   <dependency>
       <groupId>io.confluent</groupId>
       <artifactId>kafka-avro-serializer</artifactId>
       <version>7.8.0</version>
   </dependency>
   ```
   并添加 Confluent Maven 仓库 `https://packages.confluent.io/maven/`。
3. **定义 Avro schema**（`src/main/avro/OrderEvent.avsc`），用 `avro-maven-plugin` 生成 Java 类。
4. **配置序列化**：
   ```yaml
   spring.kafka.producer.properties:
     schema.registry.url: http://localhost:8085
     value.serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
   spring.kafka.consumer.properties:
     schema.registry.url: http://localhost:8085
     value.deserializer: io.confluent.kafka.serializers.KafkaAvroDeserializer
     specific.avro.reader: true
   ```
5. **验证**：发送后到 Schema Registry UI 查看主体（subject）注册成功；消费者拿到强类型 Avro 对象。
6. **注意**：schema 兼容模式（BACKWARD/TRANSITIVE）要提前规划；Avro 与 JSON 消息不混用同一 Topic。

### 案例 19：Redis / DB 幂等消费去重

**目标**：解决「消息重复投递」导致的业务重复处理（与案例 9 的传输层幂等互补）。

1. **加依赖**（二选一）：
   ```xml
   <!-- Redis 方案 -->
   <dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-data-redis</artifactId></dependency>
   <!-- 或 DB 方案：复用 spring-boot-starter-data-jdbc + MySQL 驱动 -->
   ```
2. **建去重存储**：
   - Redis：`SETNX idem:order:{orderId} 1 EX 86400`，返回 false 则跳过处理
   - DB：`CREATE TABLE consumed_msg (msg_key VARCHAR(64) PRIMARY KEY, created_at DATETIME)`，插入成功才继续
3. **在消费者入口加判断**（以 `OneToOneConsumer` 为例）：
   ```java
   public void consume(ConsumerRecord<String, Object> record) {
       String key = record.key();
       Boolean first = redisTemplate.opsForValue().setIfAbsent("idem:order:" + key, "1", Duration.ofDays(1));
       if (Boolean.FALSE.equals(first)) {
           System.out.println("[幂等跳过] 重复消息: " + key);
           return;
       }
       // 正常业务处理
   }
   ```
4. **保证原子性**：业务处理与去重标记必须在同一事务/同一 Lua 脚本内完成，否则崩溃窗口仍会重复。
5. **验证**：`POST /api/kafka/idempotent` 两次，第二次消费者打印 `[幂等跳过]`。
6. **注意**：去重 Key 建议用业务主键（`orderId`）而非 Kafka offset；TTL 要大于消息最大重试周期。

---

## 十、与 boot3-pulsar 的对照

| 能力 | Pulsar 实现 | Kafka 实现 |
|------|-------------|------------|
| 点对点 | Exclusive 订阅 | 单分区 + 单 group |
| 扇出 | 多订阅名 | 多 consumer group |
| 竞争消费 | Shared 订阅 | 同 group 多实例 + 分区分摊 |
| 按 key 保序 | Key_Shared + 分区 Topic | key 哈希分区 + 分区内有序 |
| 延迟消息 | Broker 原生 `deliverAfter` | 延迟 Topic + 定时转发（需自行实现） |
| 事务消息 | Pulsar 事务（双方案） | `executeInTransaction` + `read_committed` |
| 重试/死信 | 退避 + `deadLetterTopic` | `@RetryableTopic` + DLT |
| 请求-响应 | 无 | `ReplyingKafkaTemplate` |
| 幂等 | 无专门案例 | `enable.idempotence`（传输层） |
