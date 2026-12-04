# sb3-distributedtx-jta-atomikos 跨库分布式事务案例

基于 **Spring Boot 2.7.18 + JTA + Atomikos** 的双库分布式事务实战示例。通过两个独立的 MySQL 库（`bp_demo_m1`、`bp_demo_m2`）演示「要么都成功、要么都回滚」的原子性，使用 MyBatis 分别映射两个数据源，事务由 Atomikos 统一协调。

> ⚠️ 模块目录名虽带 `sb3`，但 pom 实际是 **Spring Boot 2.7.18**。原因：Spring Boot 3 已移除 `spring-boot-starter-jta-atomikos`，若升级到 Boot 3 需改为 Atomikos 原生集成方案。

---

## 一、案例总览

| 案例 | 接口 | 预期结果 | 核心代码 |
|------|------|----------|----------|
| 正常提交 | `POST /api/tx/commit` | 两个库各新增一条记录 | `DistributedTxService.commitBoth()` |
| 异常回滚 | `POST /api/tx/rollback` | 抛异常后两个库均无新增记录 | `DistributedTxService.rollbackBoth()` |
| 结果查询 | `GET /api/tx/records` | 返回两个库当前记录数 | `DistributedTxService.records()` |

三个接口共用同一个 `@Transactional` 事务边界，事务管理器由 Spring Boot 自动配置的 `JtaTransactionManager` 提供。

---

## 二、技术架构

```
                       ┌──────────────────────────┐
   POST /api/tx/*  →   │  DistributedTxService    │  @Transactional（JTA）
                       │  ├─ M1Service            │
                       │  └─ M2Service            │
                       └────────────┬─────────────┘
                                    │
              ┌─────────────────────┴─────────────────────┐
              │                                           │
     ┌────────▼────────┐                         ┌────────▼────────┐
     │  M1Mapper       │                         │  M2Mapper       │
     │  m1SqlSession   │                         │  m2SqlSession   │
     └────────┬────────┘                         └────────┬────────┘
              │                                           │
     ┌────────▼────────┐                         ┌────────▼────────┐
     │ AtomikosDSBean  │                         │ AtomikosDSBean  │
     │ (m1DataSource)  │                         │ (m2DataSource)  │
     └────────┬────────┘                         └────────┬────────┘
              │                                           │
      bp_demo_m1.T_M1                             bp_demo_m2.T_M2
              └──────────── Atomikos JTA 统一协调 ────────┘
```

### 关键实现

| 能力 | 代码位置 | 说明 |
|------|----------|------|
| XA 数据源 | `config/ds/DataSourceConfig.java` | `AtomikosDataSourceBean` 包装 `MysqlXADataSource`，`uniqueResourceName` 分别为 `m1DataSource` / `m2DataSource` |
| 事务管理器 | Spring Boot 自动配置 | `spring-boot-starter-jta-atomikos` 提供 `JtaTransactionManager`，无需手写 |
| MyBatis 双映射 | `config/ds/MybatisM1Config.java`、`MybatisM2Config.java` | 各自 `SqlSessionFactory` + `SqlSessionTemplate`，分别扫描 `mapper/m1/*.xml`、`mapper/m2/*.xml` |
| JdbcTemplate | `config/ds/JdbcTemplateDataSourceConfig.java` | `m1JdbcTemplate` / `m2JdbcTemplate`，供扩展使用 |
| 业务服务 | `service/M1Service.java`、`M2Service.java`、`DistributedTxService.java` | 单库写入 + 跨库编排 |
| REST 入口 | `controller/DsTestController.java` | 3 个案例接口 + 原有 `/ds1` 兼容接口 |
| Mapper 接口/XML | `mapper/m1/`、`mapper/m2/` | 接口与 XML namespace 一一对应，`@Param` 绑定参数 |

---

## 三、前置准备

### 3.1 初始化数据库

```bash
mysql -uroot -p < docs/init/init.sql
```

脚本会创建：
- 数据库 `bp_demo_m1`，表 `T_M1 (ID, NAME, AGE)`
- 数据库 `bp_demo_m2`，表 `T_M2 (ID, NAME, AGE)`

### 3.2 连接配置（`application.yml`）

- 端口：`server.port: 8082`
- `spring.datasource.druid.master1.url` → `jdbc:mysql://127.0.0.1:3306/bp_demo_m1`
- `spring.datasource.druid.master2.url` → `jdbc:mysql://127.0.0.1:3306/bp_demo_m2`
- 用户名 / 密码按实际环境修改

> 前缀 `spring.datasource.druid.*` 是历史沿用，仅用于 `@ConfigurationProperties` 绑定连接参数；项目未引入 Druid 依赖，连接池参数由 `AtomikosDataSourceBean` 控制。

---

## 四、运行与验证

```bash
# 启动（仓库/临时目录指向 D/E 盘，避免写入 C 盘）
TEMP=E:/wbtmp TMP=E:/wbtmp mvn -f pom.xml \
  -Dmaven.repo.local=D:/Apache/localRepository spring-boot:run
```

### 4.1 验证正常提交

```bash
# 记录初始数量
curl 'http://localhost:8082/api/tx/records'

# 提交：两库各写一条
curl -X POST 'http://localhost:8082/api/tx/commit?name=commit-demo&age=20'

# 再查：两个库的数量各 +1
curl 'http://localhost:8082/api/tx/records'
```

### 4.2 验证异常回滚

```bash
# 回滚：写完后故意抛异常
curl -X POST 'http://localhost:8082/api/tx/rollback?name=rollback-demo&age=30'
# 返回 OK: 已按预期跨库回滚（模拟业务失败，验证跨库回滚）

# 再查：两个库的数量都没有变化
curl 'http://localhost:8082/api/tx/records'
```

> 控制台应能看到 `[JTA] 故意抛异常，触发两库统一回滚` 日志；若两库数量不一致，说明 XA 未生效，检查数据源是否被普通连接池替换。

### 4.3 实测结果（2026-12-04，本地 MySQL + 应用已启动）

| 步骤 | 接口 | 响应 | T_M1 | T_M2 |
|------|------|------|------|------|
| 初始状态 | `GET /api/tx/records` | `T_M1(m1库)=0, T_M2(m2库)=0` | 0 | 0 |
| 正常提交 | `POST /api/tx/commit?name=commit-demo&age=20` | `OK: 两库写入完成并统一提交` | **1** | **1** |
| 异常回滚 | `POST /api/tx/rollback?name=rollback-demo&age=30` | `OK: 已按预期跨库回滚（模拟业务失败，验证跨库回滚）` | **1** | **1** |

**结论**：提交时两个独立库同时落库；方法内抛异常时两个库均无新增记录 —— Atomikos JTA 的跨库原子性实测通过。验证后库中留有 m1 / m2 各一条 `commit-demo` 数据。

### 4.4 MockMvc 自动化测试实测结果（2026-12-04）

测试类：`src/test/java/com/small/rose/distributedtx/Sb3DistributedtxJtaAtomikosApplicationTests.java`

- 使用 `@AutoConfigureMockMvc` + `MockMvc` 在进程内发请求，`andDo(print())` 打印完整请求/响应报文，同时用 log 输出响应体
- **测试类不加 `@Transactional`**：否则测试事务会包裹业务事务、吞掉 JTA 回滚边界，回滚场景测不出来
- `@TestPropertySource` 将 Atomikos 事务日志隔离到 `target/test-txlogs`，避免与正在运行的应用抢占日志目录
- pom 补 `spring-boot-starter-test`（test scope）

运行命令：

```bash
TEMP=E:/wbtmp TMP=E:/wbtmp mvn -f pom.xml \
  -Dmaven.repo.local=D:/Apache/localRepository test
```

结果：`Tests run: 2, Failures: 0, Errors: 0, BUILD SUCCESS`

| 步骤 | 请求 | 响应体 | T_M1 | T_M2 |
|------|------|--------|------|------|
| 初始 | `GET /api/tx/records` | `T_M1(m1库)=1, T_M2(m2库)=1` | 1 | 1 |
| 正常提交 | `POST /api/tx/commit?name=mock-commit&age=20` | `OK: 两库写入完成并统一提交` | **2** | **2** |
| 异常回滚 | `POST /api/tx/rollback?name=mock-rollback&age=30` | `OK: 已按预期跨库回滚（模拟业务失败，验证跨库回滚）` | **2** | **2** |

> 初始值为 `1/1` 是 4.3 节 curl 验证留下的 `commit-demo`；提交后 `2/2`、回滚后仍 `2/2`，再次印证跨库原子性。

**清理 SQL**（涵盖 4.3 / 4.4 两批实测数据）：

```sql
DELETE FROM bp_demo_m1.T_M1 WHERE NAME IN ('commit-demo', 'mock-commit');
DELETE FROM bp_demo_m2.T_M2 WHERE NAME IN ('commit-demo', 'mock-commit');
```

---

## 五、注意事项（踩坑提示）

1. **不能用普通连接池冒充 XA**：Hikari/Druid 的普通连接不参与 JTA，必须用 `AtomikosDataSourceBean` 包装 `MysqlXADataSource`，否则「回滚」只回滚其中一个库。
2. **不要注册 `DataSourceTransactionManager`**：两个本地事务管理器会抢走 `@Transactional`，导致 Atomikos 形同虚设；当前代码已移除，统一用 Boot 自动配置的 `JtaTransactionManager`。
3. **两个库必须真实独立**：若两个数据源指向同一个 database，本地事务也能「假装成功」，无法验证 XA 价值；示例已拆成 `bp_demo_m1` / `bp_demo_m2`。
4. **Mapper XML 路径与 namespace**：M1 在 `mapper/m1/`、M2 在 `mapper/m2/`，namespace 必须分别是接口全限定名；此前 M2 的 XML 被误放在 `mapper/m1/m2/` 下且 namespace 指向其它项目，已修正。
5. **接口参数需 `@Param`**：多参数 Mapper 方法未加 `@Param` 时，`#{name}` / `#{age}` 无法绑定，已补。
6. **事务日志目录**：Atomikos 默认在当前工作目录写 `transaction-logs/`，生产环境需配置持久化路径并保证可写；容器部署建议挂载卷。
7. **Lombok 注解处理器版本**：pom 中 `annotationProcessorPaths` 的 lombok 未写 version 会导致编译失败，已补 `${lombok.version}`。
8. **历史遗留类**：`config/properties/Ds1Properties.java`、`Ds2Properties.java` 当前未参与配置（保留供参考）；`application.properties` 仅定义应用名，与 `application.yml` 共存不冲突。
9. **示例未做幂等/防重**：重复调用 `/api/tx/commit` 会重复插入，演示用途，生产需自行加幂等控制。
