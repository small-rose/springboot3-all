# springboot3-all

一组独立的 Spring Boot 实战示例工程，聚焦 **消息中间件（Apache Pulsar / Kafka / RocketMQ）** 与 **分布式事务（JTA / Atomikos）** 两类后端高频场景。每个模块自带完整案例、README 与可运行的验证方式。

> 本目录是普通工作目录，**没有根 `pom.xml`**，各模块独立构建、独立启动，并非 Maven 多模块聚合工程。

---

## 一、模块一览

| 模块 | 框架版本 | 端口 | 主题 | 详情 |
|------|----------|------|------|------|
| [`sb3-distributedtx-jta-atomikos/`](sb3-distributedtx-jta-atomikos/README.md) | Spring Boot 2.7.18 / Java 17 | 8082 | Atomikos JTA 双库 XA 分布式事务 | [README](sb3-distributedtx-jta-atomikos/README.md) |
| [`boot3-pulsar/`](boot3-pulsar/README.md) | Spring Boot 3.5.16 / Java 17 | 8081 | Spring Pulsar 七类消息模式 | [README](boot3-pulsar/README.md) |
| [`boot3-kafka/`](boot3-kafka/README.md) | Spring Boot 3.5.16 / Java 17 | 8083 | Spring Kafka 十六类消息模式 | [README](boot3-kafka/README.md) |
| [`boot3-rocketmq/`](boot3-rocketmq/README.md) | Spring Boot 3.5.16 / Java 17 | 8084 | RocketMQ 十八类消息模式（v4 remoting） | [README](boot3-rocketmq/README.md) |

> 注意：`sb3-distributedtx-jta-atomikos` 目录名带 `sb3`，但 pom 实际是 **Spring Boot 2.7.18**。Boot 3 已移除 `spring-boot-starter-jta-atomikos`，若升级需改用 Atomikos 原生集成方案。

---

## 二、模块速览


### sb3-distributedtx-jta-atomikos

两个真实独立的 MySQL 库（`bp_demo_m1`、`bp_demo_m2`）通过 `AtomikosDataSourceBean` 包装 `MysqlXADataSource`，由 Boot 自动配置的 `JtaTransactionManager` 统一协调，演示「要么都成功、要么都回滚」：

| 接口 | 作用 |
|------|------|
| `POST /api/tx/commit` | 两库各写一条并提交 |
| `POST /api/tx/rollback` | 两库写入后故意抛异常，验证统一回滚 |
| `GET /api/tx/records` | 查询两库当前记录数 |

详细架构、初始化 SQL、实测结果与注意事项见 [模块 README](sb3-distributedtx-jta-atomikos/README.md)。

### boot3-pulsar

基于 `spring-boot-starter-pulsar`，统一使用 `OrderEvent`（JSON Schema）作为消息体，覆盖七类场景：

| # | 场景 | Topic | 订阅类型 | 核心机制 |
|---|------|-------|----------|----------|
| 1 | 点对点 | `order-p2p` | Exclusive | 单订阅单消费者，全局有序 |
| 2 | 扇出 | `order-fanout` | Exclusive（多订阅名） | 每个订阅独立收到全量消息 |
| 3/4 | 竞争消费 | `order-m2m` | Shared（同订阅名） | 轮流分发 + ack 超时 + 退避 + 死信 |
| 5 | 按 key 保序 | `order-ordered`（12 分区） | Key_Shared | 同 key 固定落同一分区/消费者 |
| 6 | 延迟消息 | `order-delay` | Exclusive | `deliverAfter` / `deliverAt` |
| 7 | 事务消息（双方案） | `order-txn-in` → `order-txn-out` | Shared | 容器级事务 / 手动本地事务 |

详细配置、REST 触发接口与踩坑提示见 [模块 README](boot3-pulsar/README.md)。

### boot3-kafka

基于 `spring-kafka` 的消息模式案例，统一使用 `OrderEvent`（Java 17 record + JSON）为主消息体，另含 `PaymentEvent` / `DelayEnvelope` / `ReplyEvent` 三种差异化消息体，覆盖 16 个已落地案例：

- **A 层基础模型（5 个）**：点对点、扇出、竞争消费、按 key 保序、延迟消息（延迟 Topic + 定时转发）
- **B 层 Kafka 特有（11 个）**：指定分区、批量收发、事务消息、幂等生产者、重试+DLT、手动 ack、offset 回溯/手动分配、请求-响应、Header 透传、重平衡监听、拦截器埋点
- **C 层进阶（3 个）**：Kafka Streams 聚合、Schema Registry + Avro、Redis/DB 幂等去重 —— 未落代码，README 提供详细实现步骤

详细目录规划、16 个场景详解、C 层实现步骤与实测结果见 [模块 README](boot3-kafka/README.md)。

### boot3-rocketmq

基于 `rocketmq-spring-boot-starter 2.3.3`（v4 remoting 直连 Broker，Boot 官方 BOM 不管理该依赖，版本显式声明），统一使用 `OrderEvent`（Java 17 record + JSON）为主消息体，另含 `PaymentEvent` / `DelayEnvelope` / `ReplyEvent` 三种差异化消息体，覆盖 18 个已落地案例：

- **A 层基础模型（5 个）**：点对点、广播扇出（同 group + BROADCASTING）、竞争消费、按 key 保序、原生延迟消息
- **B 层 RocketMQ 特有（13 个）**：事务半消息+回查、Tag/SQL92 过滤、全局顺序、批量收发、单向发送、请求-响应、重试死信、重投控制、Pull 拉取、消息轨迹、ACL、消息压缩
- **C 层进阶（4 个）**：RocketMQ Streams、Schema Registry + Avro、Redis/DB 幂等去重、v5 gRPC Proxy 路线 —— 未落代码，README 提供详细实现步骤

详细目录规划、18 个场景详解、C 层实现步骤与实测结果见 [模块 README](boot3-rocketmq/README.md)。

---

## 三、公共构建约定

所有构建命令统一把仓库与临时目录指向 D/E 盘，避免写入 C 盘：

```bash
TEMP=E:/wbtmp TMP=E:/wbtmp mvn -f <模块>/pom.xml \
  -Dmaven.repo.local=D:/Apache/localRepository <goal>
```

- Maven 本地仓库：`D:/Apache/localRepository`
- 构建临时目录：`E:/wbtmp`
- 各模块编译产物：模块目录下的 `target/`

---

## 四、运行前提

| 模块 | 外部依赖 | 准备动作 |
|------|----------|----------|
| `boot3-pulsar` | Pulsar standalone（Broker 6650 / Admin 8080） | 应用 `broker.conf.snippet` 配置；在 Pulsar 安装目录执行 `init-topics.sh` 建 Topic 与初始化事务协调器 |
| `sb3-distributedtx-jta-atomikos` | MySQL（127.0.0.1:3306） | 执行 `docs/init/init.sql` 创建 `bp_demo_m1` / `bp_demo_m2`，按环境修改 `application.yml` 账号密码 |
| `boot3-kafka` | 可选 Kafka（localhost:9092，Kafka UI 8080） | `docs/kafka/docker-compose.yml` 仅提供未执行；测试用 Embedded Kafka 无需外部 Broker，`NewTopic` Bean 自动建 Topic |
| `boot3-rocketmq` | 自建 RocketMQ 5.x Broker（NameServer 9876 / remoting 10911） | `docs/rocketmq/{docker-compose.yml,broker.conf,init-topics.sh}` 仅提供未执行；离线测试用 MockMvc+Mockito 无需 Broker |

四个模块端口已错开（8081 / 8082 / 8083 / 8084），可同时启动。

---

## 五、验证状态

| 模块 | 验证方式 | 结果 |
|------|----------|------|
| `sb3-distributedtx-jta-atomikos` | 本地 MySQL + 应用启动后 curl 三步验证 | 提交 `0/0 → 1/1`，回滚后仍 `1/1`，跨库原子性通过 |
| `sb3-distributedtx-jta-atomikos` | MockMvc 自动化测试（`mvn test`） | `Tests run: 2, Failures: 0, Errors: 0`，提交 `1/1 → 2/2`，回滚后仍 `2/2` |
| `boot3-pulsar` | `mvn compile` | BUILD SUCCESS（23 个源文件）；未启动 Broker 做端到端消费实测 |
| `boot3-kafka` | `mvn compile` | BUILD SUCCESS（39 个源文件） |
| `boot3-kafka` | Embedded Kafka + MockMvc 实测（`mvn test`） | `Tests run: 3, Failures: 0, Errors: 0`，16 个接口全 200，收发闭环符合预期 |
| `boot3-rocketmq` | `mvn compile` | BUILD SUCCESS（38 个源文件） |
| `boot3-rocketmq` | 离线 MockMvc + Mockito 实测（`mvn test`） | `Tests run: 2, Failures: 0, Errors: 0`，21 次请求全 200，无需外部 Broker |

实测数据与完整报文见 [JTA 模块 README 第 4.3 / 4.4 节](sb3-distributedtx-jta-atomikos/README.md)、[Kafka 模块 README 第八节](boot3-kafka/README.md) 与 [RocketMQ 模块 README 第七节](boot3-rocketmq/README.md)。

---

## 六、目录说明

- `sb3-distributedtx-jta-atomikos/`：JTA / Atomikos 案例模块
- `boot3-pulsar/`：Spring Pulsar 案例模块
- `boot3-kafka/`：Spring Kafka 案例模块（含 `docs/kafka/` Docker Compose 与 Topic 脚本）
- `boot3-rocketmq/`：RocketMQ 案例模块（含 `docs/rocketmq/` Docker Compose、Broker 配置、Topic 与接口测试脚本）
- `transaction-logs/`：Atomikos 运行时生成的事务日志目录，非源码，应用停止后可按需清理
- `.workbuddy/`：项目数据目录，请勿删除
