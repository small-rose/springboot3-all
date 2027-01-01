# boot3-pulsar 应用场景案例

基于 **Spring Boot 3.5.16 + Spring Pulsar 1.2.18 + Apache Pulsar Client 4.0.11**（Java 17）的消息模式实战示例。所有场景统一使用订单事件 `OrderEvent`（JSON Schema）作为消息体，覆盖点对点、扇出、竞争消费、按 key 保序、延迟投递、事务消息（含双方案对照）六类典型应用场景。

---

## 一、组件版本

所有依赖版本由 `pom.xml` 中的 Spring Boot parent BOM **统一管理**，项目未单独指定第三方依赖版本。

| 组件 | 版本 | 来源 / 说明 |
|------|------|-------------|
| JDK | Java 17 | `pom.xml` 的 `<java.version>17</java.version>` |
| Spring Boot | 3.5.16 | parent `spring-boot-starter-parent`，决定下表全部版本 |
| Maven Wrapper | Maven 3.10.2 | `.mvn/wrapper/maven-wrapper.properties`（wrapperVersion 3.3.4，`distributionType=only-script`） |
| Spring Boot Maven Plugin | 3.5.16 | 由 parent 的 `pluginManagement` 管理 |
| `spring-boot-starter-pulsar` | 3.5.16 | Boot 管理的 Starter |
| Spring Pulsar（`spring-pulsar` / `spring-pulsar-client` 等） | 1.2.18 | Boot 属性 `spring-pulsar.version`，经 `spring-pulsar-bom` 引入 |
| Apache Pulsar Client（`pulsar-client-all` / `pulsar-client-api` / `pulsar-client-admin-api`） | 4.0.11 | Boot 属性 `pulsar.version` → `pulsar-bom`；注意 `spring-pulsar 1.2.18` 自身声明 `pulsar-client-all:3.3.9`，但被 Boot BOM 覆盖，实际解析为 **4.0.11** |
| Pulsar Broker（外部服务，建议版本） | 4.0.x | 本模块事务配置与 `initialize-transaction-coordinator-metadata` 命令按 Pulsar 4.0.x 验证 |
| `spring-boot-starter-web` | 3.5.16 | REST 触发接口（`DemoController`） |
| `spring-boot-starter-actuator` | 3.5.16 | 运维指标端点 |
| `spring-boot-starter-validation` | 3.5.16 | 参数校验 |
| Jackson（`jackson-bom` / `jackson-databind`） | 2.21.4 | Boot 属性 `jackson-bom.version`，用于 `OrderEvent` JSON Schema 序列化 |
| `spring-boot-starter-test`（JUnit Jupiter / Mockito） | 3.5.16（JUnit 5.12.2 / Mockito 5.17.0） | `test` scope |
| `spring-boot-properties-migrator` | 3.5.16 | `runtime` scope，配置属性迁移提示 |

**端口约定**：应用 HTTP `8081`、Pulsar 二进制协议 `6650`、Pulsar Admin HTTP `8080`，三者不冲突。

---

## 二、目录结构

```
boot3-pulsar/
├── README.md                          # 本文档：版本、目录、场景总览与案例详解
├── pom.xml                            # Boot 3.5.16 parent（Java 17）
├── .gitignore / .gitattributes        # 工程骨架
├── mvnw / mvnw.cmd / .mvn/wrapper/    # Maven Wrapper（Maven 3.10.2）
└── src/
    ├── main/java/com/small/rose/boot3pulsar/
    │   ├── Boot3PulsarApplication.java          # 启动类
    │   ├── common/
    │   │   └── TopicConstants.java              # Topic / 订阅名 / 死信常量（persistent://public/default/）
    │   ├── config/
    │   │   ├── PulsarConfig.java                # JSON Schema 映射 + 事务超时 30s
    │   │   ├── PulsarTopicConfig.java           # CommandLineRunner 启动时补建 Topic
    │   │   ├── ConsumerCustomizerConfig.java    # 全局消费者定制：接收队列 1000 + retry
    │   │   └── BackoffConfig.java               # nack 退避（1s→2s→…→30s）+ 死信策略
    │   ├── dto/
    │   │   └── OrderEvent.java                  # 统一订单事件消息体（JSON Schema）
    │   ├── producer/
    │   │   ├── SimpleProducer.java              # 通用发送（p2p / fanout / m2m / txn-in）
    │   │   ├── OrderedProducer.java             # 按 key + CustomPartition 路由保序
    │   │   ├── DelayedProducer.java             # deliverAfter / deliverAt 延迟投递
    │   │   └── txn/
    │   │       ├── TransactionalProducerServiceA.java  # 容器级事务内 send
    │   │       └── TransactionalProducerServiceB.java  # executeInTransaction 本地事务
    │   ├── consumer/
    │   │   ├── p2p/OneToOneConsumer.java              # 场景 1：Exclusive 独占
    │   │   ├── fanout/FanoutConsumerA/B/C.java        # 场景 2：多订阅名扇出
    │   │   ├── competing/CompetingWorkerA/B.java      # 场景 3/4：Shared 竞争消费
    │   │   ├── ordered/KeySharedConsumer.java         # 场景 5：Key_Shared 保序
    │   │   ├── delay/DelayConsumer.java               # 场景 6：延迟消息接收
    │   │   └── txn/TxnConsumeProduceConsumerA/B.java  # 场景 7：事务收发对照
    │   └── controller/
    │       └── DemoController.java              # 统一 REST 触发入口
    ├── main/resources/
    │   ├── application.yaml                     # 端口 8081、Client/Admin 地址、事务与默认生产消费配置
    │   └── broker/
    │       ├── broker.conf.snippet              # Broker 事务三开关配置片段
    │       └── init-topics.sh                   # Topic / 命名空间 / 事务元数据初始化脚本
    └── test/java/com/small/rose/boot3pulsar/
        └── Boot3PulsarApplicationTests.java     # Spring 上下文加载测试
```

主源码共 **23 个 Java 文件**：1 启动类 + 1 常量 + 4 配置 + 1 DTO + 5 生产者 + 10 消费者 + 1 控制器；另有 3 个 resources 文件与 1 个测试类。

---

## 三、场景总览

| # | 场景 | Topic | 订阅类型 | 生产者 | 消费者 | 核心机制 |
|---|------|-------|----------|--------|--------|----------|
| 1 | 1 对 1 点对点 | `order-p2p` | Exclusive | `SimpleProducer` | `OneToOneConsumer` | 单订阅单消费者，全局有序 |
| 2 | 1 对 N 扇出 | `order-fanout` | Exclusive（多订阅名） | `SimpleProducer` | `FanoutConsumerA/B/C` | 每个订阅独立收到全量消息 |
| 3/4 | N 对 N 竞争消费 | `order-m2m` | Shared（同订阅名） | `SimpleProducer` | `CompetingWorkerA/B` | 消息轮流分发 + ack 超时 + 退避 + 死信 |
| 5 | 按 key 保序消费 | `order-ordered`（12 分区） | Key_Shared | `OrderedProducer` | `KeySharedConsumer` | 同 key 固定落到同一分区/消费者 |
| 6 | 延迟消息 | `order-delay` | Exclusive | `DelayedProducer` | `DelayConsumer` | `deliverAfter` / `deliverAt` |
| 7 | 事务消息（双方案） | `order-txn-in` → `order-txn-out` | Shared | `TransactionalProducerServiceA/B` | `TxnConsumeProduceConsumerA/B` | 容器级事务 / 手动本地事务 |

Topic 常量统一定义在 `com.small.rose.boot3pulsar.common.TopicConstants`，完整路径前缀为 `persistent://public/default/`。

---

## 四、前置准备

### 4.1 Broker 配置（`src/main/resources/broker/broker.conf.snippet`）

```
transactionCoordinatorEnabled=true                 # 事务总开关
systemTopicEnabled=true                            # 系统 Topic（事务依赖）
acknowledgmentAtBatchIndexLevelEnabled=true        # 批次级别 ack（事务必需）
allowAutoTopicCreation=false                       # 生产环境关闭自动创建
allowAutoSubscriptionCreation=false
```

### 4.2 Topic 与元数据初始化（`src/main/resources/broker/init-topics.sh`）

> 脚本内部使用 `bin/pulsar-admin` / `bin/pulsar` 相对路径，必须先 `cd` 到 Pulsar 安装目录，再用绝对路径引用该脚本执行。

- 创建 6 个非分区 Topic：`order-p2p`、`order-fanout`、`order-m2m`、`order-delay`、`order-txn-in`、`order-txn-out`，以及死信 Topic `dlq-common`
- 创建 12 分区 Topic `order-ordered`（顺序场景）
- 命名空间开启延迟消息：`bin/pulsar-admin namespaces enable-delayed-message public/default`
- 首次部署初始化事务协调器元数据：`bin/pulsar initialize-transaction-coordinator-metadata -cs localhost:2181 -c standalone`

> 应用启动时 `PulsarTopicConfig`（`CommandLineRunner`）也会通过 `PulsarAdmin` 自动补建 Topic，仅为演示方便；生产环境应关闭自动建 Topic，改由脚本或运维流程管理。

### 4.3 应用配置要点（`application.yaml`）

- `server.port: 8081`：应用 HTTP 端口，与 Pulsar Admin 的 8080 错开
- `spring.pulsar.client.service-url: pulsar://localhost:6650`（二进制协议端口）
- `spring.pulsar.admin.service-url: http://localhost:8080`（HTTP 管理端口，用于建 Topic）
- `spring.pulsar.transaction.enabled: true` + client `enable-transaction: true`（事务场景必需）
- `spring.pulsar.defaults.topic.enabled: true`：允许模板侧按默认 tenant/namespace 自动创建 Topic；Broker 端 `allowAutoTopicCreation=false` 只限制 Broker 自动建 Topic，两者含义不同
- Producer：开启批处理（最多 1000 条 / 10ms）+ LZ4 压缩；Consumer 全局默认 `shared` 订阅、`earliest` 起始位置、开启 retry
- `PulsarConfig` 注册 JSON Schema 映射，并将容器侧 / 模板侧事务超时均设为 30 秒

---

## 五、场景案例详解

### 场景 1：1 对 1 点对点（Exclusive）

**业务语义**：一条订单只由一个固定消费者处理，且需要全局有序，例如账务流水串行入账。

```
生产者 → order-p2p → 单个消费者（Exclusive 订阅，concurrency=1）
```

- **消费者**：`consumer/p2p/OneToOneConsumer.java`
  - `subscriptionType = Exclusive`，`concurrency = "1"`，`ackMode = BATCH`
  - Exclusive 订阅同一时间只允许一个消费者持有，因此严格按生产顺序消费
- **生产者**：`SimpleProducer.sendToTopic()`，以 `orderId` 作为消息 key
- **触发**：`POST /api/demo/send/order-p2p?userId=user1`
- **预期日志**：`[P2P 消费者] 收到消息: OrderEvent{...}`

---

### 场景 2：1 对 N 扇出（Fanout）

**业务语义**：同一条订单事件需要被多个下游系统各自完整消费，例如订单创建后同时通知风控、积分、物流三个系统。

```
生产者 → order-fanout ┬→ fanout-a-sub（Exclusive）→ 消费者 A
                      ├→ fanout-b-sub（Exclusive）→ 消费者 B
                      └→ fanout-c-sub（Exclusive）→ 消费者 C
```

- **消费者**：`consumer/fanout/FanoutConsumerA.java`、`FanoutConsumerB.java`、`FanoutConsumerC.java`
  - 三个监听器使用**不同的订阅名**，每个订阅独立维护游标，因此每条消息都被三个消费者各收到一次
  - 均为 `Exclusive` 订阅 + `ackMode = BATCH`
- **生产者**：`DemoController.sendFanout()` → `SimpleProducer.sendToTopic(ORDER_FANOUT, event)`
- **触发**：`POST /api/demo/send/fanout?userId=user1`
- **预期日志**：A / B / C 三行日志同时出现，消息内容相同

> 对比场景 3：扇出靠「不同订阅名」实现全量广播；竞争消费靠「相同订阅名」实现消息分摊。

---

### 场景 3/4：N 对 N 竞争消费（Shared）

**业务语义**：多个生产者发送订单，多个工作节点平摊处理，例如订单履约 worker 集群横向扩容。

```
多个生产者 → order-m2m → 同一订阅 order-m2m-sub（Shared）→ Worker A / Worker B（各 concurrency=4）
```

- **消费者**：`consumer/competing/CompetingWorkerA.java`、`CompetingWorkerB.java`
  - 相同 `subscriptionName = order-m2m-sub` + `SubscriptionType.Shared`，消息在 8 个并发线程间轮流分发
  - `ackMode = RECORD`，`properties = {"ackTimeoutMillis=60000"}`：60 秒未 ack 自动重投
  - `negativeAckRedeliveryBackoff = "nackBackoff"`：nack 重试 1s → 2s → 4s … 最多 30s（`config/BackoffConfig.java`）
  - `deadLetterPolicy = "orderDlqPolicy"`：最多重试 3 次后进入死信 Topic `dlq-common`
- **生产者**：`SimpleProducer.sendToTopic()`
- **触发**：`POST /api/demo/send/order-m2m?userId=user1`（可连续多次发送观察分摊）
- **预期日志**：`[竞争消费者 A/B] ... 线程: ...`，同一批消息分散到不同线程

> 注意：重试与死信只对 **Shared / Key_Shared** 订阅生效，`Exclusive` / `Failover` 下不会触发。

---

### 场景 5：按 key 保序消费（分区 Topic + Key_Shared）

**业务语义**：同一订单的状态变更必须按顺序处理，不同订单之间可以并行，例如订单状态机流转。

```
生产者（key=orderId，CustomPartition 路由）→ order-ordered（12 分区）
        → Key_Shared 订阅 → 同 key 固定由同一消费者串行处理
```

- **生产者**：`producer/OrderedProducer.java`
  - 消息 key 取 `event.getOrderId()`
  - `messageRoutingMode = CustomPartition`，由 key 的 hash 决定分区，保证同 key 落到同一分区
- **消费者**：`consumer/ordered/KeySharedConsumer.java`
  - `SubscriptionType.Key_Shared`，`concurrency = "12"`（与分区数一致）
  - `ackMode` 未设置走手动模式：处理成功 `consumer.acknowledge(messageId)`，失败 `consumer.negativeAcknowledge(messageId)` 触发重投
- **触发**：`POST /api/demo/send/ordered?key=order-key-123`（相同 key 连发多条）
- **预期日志**：相同 `key=` 的消息始终由同一消费者线程按发送顺序打印

---

### 场景 6：延迟消息

**业务语义**：消息发出后延迟一段时间才对消费者可见，例如订单 30 分钟未支付自动关单、定时提醒。

- **生产者**：`producer/DelayedProducer.java`
  - `sendAfter(event, delay, unit)`：`deliverAfter`，相对当前时间延迟
  - `sendAt(event, Instant)`：`deliverAt`，指定绝对时间点投递
- **Topic**：`order-delay`，需提前在命名空间执行 `enable-delayed-message`
- **消费者**：`consumer/delay/DelayConsumer.java`
  - `SubscriptionType.Exclusive`，`concurrency = "1"`，`ackMode = BATCH`
  - 收到消息后打印 `[延迟消息消费者] 收到消息: ...`
- **触发**：`POST /api/demo/send/delayed?seconds=10`
- **验证**：记录发送时间，观察 `[延迟消息消费者]` 日志的出现时间，间隔应约为设定的 `seconds`。命令行也可用不同订阅名旁证（不同订阅各自收到全量，不影响监听器）：
  ```bash
  bin/pulsar-client consume "persistent://public/default/order-delay" -s delay-cli-sub -n 1
  ```

---

### 场景 7：事务消息（两种方案对照）

**业务语义**：消费上游消息并发送下游消息，要求「收 + 发」原子化——要么都成功，要么都回滚重投，避免消息丢失或重复处理。Topic 流转为 `order-txn-in → order-txn-out`。

#### 方案 A：容器级事务（推荐，代码最简）

- **消费者**：`consumer/txn/TxnConsumeProduceConsumerA.java`
  - 依赖全局 `spring.pulsar.transaction.enabled=true`，容器在调用监听方法前开启事务
  - 不设置 `ackMode`、不手动 ack；方法正常返回 → 容器自动 ack 并 commit，抛异常 → rollback + 重投
  - 方法签名只接收 `OrderEvent`，不接收 `Acknowledgement`
  - 事务性监听器不能是 batch 监听器
- **生产者**：`producer/txn/TransactionalProducerServiceA.java`，`template.send()` 自动登记进当前事务
- **触发**：`POST /api/demo/send/order-txn-in?userId=user1`

#### 方案 B：手动本地事务 + MANUAL ack

- **消费者**：`consumer/txn/TxnConsumeProduceConsumerB.java`
  - `ackMode = MANUAL`，框架不碰 ack
  - 流程：收到消息 → 调用 `produceInTransaction()` → 发送成功才 `acknowledgement.acknowledge()` → 失败则 `acknowledgement.nack()` 重投
- **生产者**：`producer/txn/TransactionalProducerServiceB.java`，用 `template.executeInTransaction(...)` 开启 Pulsar 原生本地事务（不走 Spring TransactionManager）
- **边界**：send 与 ack 不在同一个事务内，两步之间崩溃会导致下游重复投递，下游消费者必须保证幂等
- **触发**：`POST /api/demo/send/order-txn-in?userId=user1`（方案 A / B 使用两个不同订阅名 `txn-sub-a`、`txn-sub-b`，各自都会收到全量消息，便于对照）

---

## 六、REST 触发接口一览

控制器：`controller/DemoController.java`，基础路径 `/api/demo`

| 接口 | 参数 | 作用 |
|------|------|------|
| `POST /send/{topic}` | `userId`（默认 `user1`） | 通用发送，topic 传不带前缀的名称，如 `order-p2p`、`order-m2m`、`order-txn-in` |
| `POST /send/fanout` | `userId`（默认 `user1`） | 发送扇出消息到 `order-fanout` |
| `POST /send/ordered` | `key`（默认 `order-key-123`） | 发送带 key 的顺序消息到 `order-ordered` |
| `POST /send/delayed` | `seconds`（默认 `10`） | 发送延迟消息到 `order-delay` |

快速验证：

```bash
curl -X POST 'http://localhost:8081/api/demo/send/order-p2p?userId=user1'
curl -X POST 'http://localhost:8081/api/demo/send/fanout?userId=user1'
curl -X POST 'http://localhost:8081/api/demo/send/order-m2m?userId=user1'
curl -X POST 'http://localhost:8081/api/demo/send/ordered?key=order-key-123'
curl -X POST 'http://localhost:8081/api/demo/send/delayed?seconds=10'
curl -X POST 'http://localhost:8081/api/demo/send/order-txn-in?userId=user1'
```

---

## 七、公共基础设施

| 能力 | 代码位置 | 说明 |
|------|----------|------|
| Topic 自动创建 | `config/PulsarTopicConfig.java` | 启动时用 `PulsarAdmin` 补建 Topic，`order-ordered` 为 12 分区 |
| JSON Schema | `config/PulsarConfig.java` | `SchemaResolver` 将 `OrderEvent` 映射为 `Schema.JSON` |
| 事务超时 | `config/PulsarConfig.java` | 容器侧与模板侧事务超时均为 30 秒 |
| 重试退避 | `config/BackoffConfig.java` | `nackBackoff`：1s 起步、2 倍递增、上限 30s |
| 死信策略 | `config/BackoffConfig.java` | 最多重投 3 次，进入 `dlq-common` 死信 Topic |
| 全局消费者定制 | `config/ConsumerCustomizerConfig.java` | `@Configuration` 已生效：接收队列 1000 + 开启 retry（仅 Shared / Key_Shared 订阅生效） |

---

## 八、运行与验证

```bash
# 1. 启动 Pulsar standalone，并应用 broker.conf.snippet 中的事务配置

# 2. 在 Pulsar 安装目录执行 Topic 初始化脚本（脚本内使用 bin/ 相对路径）
cd /path/to/pulsar
bash /path/to/boot3-pulsar/src/main/resources/broker/init-topics.sh

# 3. 启动应用（server.port 已在 application.yaml 固定为 8081，无需额外指定）
mvn -f /path/to/boot3-pulsar/pom.xml spring-boot:run
# 或 java -jar target/boot3-pulsar-0.0.1-SNAPSHOT.jar

# 4. 触发场景（见第六节 curl 示例），观察控制台各消费者日志
```

---

## 九、实现注意事项（踩坑提示）

1. **端口已错开**：`application.yaml` 已固定 `server.port: 8081`，与 Pulsar Admin 的 8080 不冲突；需要改端口时用 `--server.port=xxxx` 覆盖即可。
2. **全局消费者定制已生效**：`ConsumerCustomizerConfig` 带 `@Configuration`，`globalConsumerCustomizer` 会注册；但 `enableRetry` 仅对 Shared / Key_Shared 订阅生效，Exclusive 订阅不受影响。
3. **事务依赖 Broker 三开关**：`transactionCoordinatorEnabled`、`systemTopicEnabled`、`acknowledgmentAtBatchIndexLevelEnabled` 缺一不可；`initialize-transaction-coordinator-metadata` 在 Pulsar 4.0.x 仍是官方要求的初始化步骤（需 `-cs` 指向配置存储、`-c` 指定集群名）。
4. **全局事务开关的影响**：`spring.pulsar.transaction.enabled=true` 会让所有 `@PulsarListener` 运行在事务中；方案 B 的 MANUAL ack 与全局事务并存时，建议单独验证 ack 行为，或为不同场景拆分独立应用。
5. **死信 Topic 配置写法不一致**：`BackoffConfig` 中使用完整路径 `persistent://public/default/dlq-common`，`application.yaml` 中使用 `public/default/dlq-common`；两处语义相同但写法不同，排障时需留意。
6. **死信 Topic 不会被应用自动创建**：`PulsarTopicConfig` 启动只补建 6 个业务 Topic 和 1 个 12 分区 Topic，不含 `dlq-common`；必须先执行 `init-topics.sh`，否则重试耗尽后死信投递会失败。
7. **幂等要求**：方案 B 的「先发送后 ack」存在崩溃窗口，下游消费者必须按 `orderId` 做幂等；竞争消费场景的重投同样要求业务幂等。
8. **常量命名历史遗留**：`TopicConstants.ORDER_DEAD_QUEEN` 中的 `QUEEN` 为历史拼写（语义应为 QUEUE），但值 `persistent://public/default/dlq-common` 正确，不影响功能。
9. **配置类保留的旧代码**：`PulsarConfig` 中 `containerCustomizer` / `pulsarTransactionTemplate` 两段已被注释（且 `PulsarTransactionTemplate` 类并不存在），当前实际生效的是 `txContainerCustomizer`、`pulsarTemplateTxCustomizer`、`schemaCustomizer` 三个 Bean。
