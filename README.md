# Flink CDC Spring Boot Starter

让 Spring Boot 应用通过注解的方式轻松接入 Flink CDC 数据变更捕获能力。

## 核心特性

- **注解驱动**：使用 `@CdcListener` 注解声明监听器，自动注册到 CDC 引擎
- **多数据库支持**：支持 MySQL 和 PostgreSQL
- **多种捕获模式**：支持单条（SINGLE）、批量（BATCH）、事务（TRANSACTION）三种处理模式
- **类型安全**：基于泛型的实体监听器，自动反序列化为 Java 对象
- **Spring Boot 自动配置**：零代码集成，开箱即用

## 环境要求

| 组件 | 版本 |
|------|------|
| JDK | 17+ |
| Spring Boot | 3.5.x |
| Apache Flink | 1.20.x |
| Flink CDC | 3.3.x |

## 快速开始

### 1. 添加 Maven 依赖

```xml
<dependency>
    <groupId>com.leon</groupId>
    <artifactId>flink-cdc-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

### 2. 配置数据源

在 `application.yml` 中配置：

```yaml
flink:
  cdc:
    enabled: true
    source-type: MYSQL
    parallelism: 1
    checkpoint-interval: 10000
    mysql:
      hostname: localhost
      port: 3306
      username: root
      password: your_password
      database-list: your_database
      table-list: your_database.your_table
      # server-id: 6400  # 可选，不配置时自动随机生成
```

### 3. 定义实体类

```java
@Data
public class User {
    private Long id;
    private String name;
    private String email;
    private LocalDateTime createdAt;
}
```

### 4. 创建监听器

**单条模式（默认）：**

```java
@CdcListener(database = "your_database", table = "user")
public class UserCdcListener extends EntityListener<User> {

    @Override
    public void onInsert(User user) {
        System.out.println("新增用户: " + user);
    }

    @Override
    public void onUpdate(User before, User after) {
        System.out.println("用户更新: " + before + " -> " + after);
    }

    @Override
    public void onDelete(User user) {
        System.out.println("删除用户: " + user);
    }
}
```

**批量模式：**

```java
@CdcListener(
    database = "your_database",
    table = "order",
    mode = CaptureMode.BATCH,
    batchSize = 100,
    batchInterval = 5000
)
public class OrderCdcListener extends EntityListener<Order> {

    @Override
    public void onBatchInsert(List<Order> orders) {
        // 批量处理插入事件
        orderRepository.saveAll(orders);
    }

    @Override
    public void onBatchUpdate(List<UpdatePair<Order>> pairs) {
        // 批量处理更新事件
        pairs.forEach(pair -> {
            Order before = pair.getBefore();
            Order after = pair.getAfter();
            // 处理更新逻辑
        });
    }

    @Override
    public void onBatchDelete(List<Order> orders) {
        // 批量处理删除事件
    }
}
```

## 配置项说明

### 基础配置

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| `flink.cdc.enabled` | boolean | `true` | 是否启用 Flink CDC 自动配置 |
| `flink.cdc.source-type` | enum | `MYSQL` | 数据源类型：`MYSQL`、`POSTGRES` |
| `flink.cdc.parallelism` | int | `1` | Flink 作业并行度 |
| `flink.cdc.checkpoint-interval` | long | `10000` | Checkpoint 间隔（毫秒），设为 0 禁用 |

### MySQL 配置

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| `flink.cdc.mysql.hostname` | String | `localhost` | MySQL 主机地址 |
| `flink.cdc.mysql.port` | int | `3306` | MySQL 端口 |
| `flink.cdc.mysql.username` | String | - | 数据库用户名 |
| `flink.cdc.mysql.password` | String | - | 数据库密码 |
| `flink.cdc.mysql.database-list` | String | - | 监听的数据库列表，逗号分隔 |
| `flink.cdc.mysql.table-list` | String | - | 监听的表列表，格式：`db.table`，逗号分隔 |
| `flink.cdc.mysql.server-id` | Integer | - | MySQL 从库 Server ID，可选。不配置时 Flink CDC 自动在 5400-6400 之间随机生成 |

### PostgreSQL 配置

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| `flink.cdc.postgres.hostname` | String | `localhost` | PostgreSQL 主机地址 |
| `flink.cdc.postgres.port` | int | `5432` | PostgreSQL 端口 |
| `flink.cdc.postgres.username` | String | - | 数据库用户名 |
| `flink.cdc.postgres.password` | String | - | 数据库密码 |
| `flink.cdc.postgres.database-list` | String | - | 监听的数据库列表 |
| `flink.cdc.postgres.schema-list` | String | `public` | 监听的 Schema 列表 |
| `flink.cdc.postgres.table-list` | String | - | 监听的表列表 |
| `flink.cdc.postgres.slot-name` | String | `flink_cdc` | 复制槽名称 |
| `flink.cdc.postgres.decoding-plugin-name` | String | `pgoutput` | 解码插件名称 |

## 核心注解与接口

### @CdcListener

标记一个类为 CDC 事件监听器，必须配合 `EntityListener` 使用。

| 属性 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `database` | String | 必填 | 监听的数据库名 |
| `table` | String | 必填 | 监听的表名 |
| `mode` | CaptureMode | `SINGLE` | 捕获模式 |
| `batchSize` | int | `100` | 批量模式下缓冲区大小 |
| `batchInterval` | long | `5000` | 批量模式下刷新间隔（毫秒） |

### CaptureMode

捕获模式枚举：

| 值 | 说明 |
|----|------|
| `SINGLE` | 逐条处理变更事件 |
| `BATCH` | 缓冲变更事件后批量处理 |
| `TRANSACTION` | 按事务边界分组批量处理 |

### EntityListener\<T\>

实体监听器抽象基类，泛型参数 `T` 为监听的实体类型。

**单条模式回调方法：**

| 方法 | 说明 |
|------|------|
| `onInsert(T data)` | 新增数据时触发 |
| `onUpdate(T before, T after)` | 更新数据时触发，提供更新前后的数据 |
| `onDelete(T data)` | 删除数据时触发 |

**批量模式回调方法：**

| 方法 | 说明 |
|------|------|
| `onBatchInsert(List<T> dataList)` | 批量新增时触发 |
| `onBatchUpdate(List<UpdatePair<T>> pairs)` | 批量更新时触发 |
| `onBatchDelete(List<T> dataList)` | 批量删除时触发 |

### UpdatePair\<T\>

更新事件的前后数据对：

| 方法 | 说明 |
|------|------|
| `getBefore()` | 获取更新前的数据 |
| `getAfter()` | 获取更新后的数据 |

## 项目模块结构

```
flink-cdc-spring-boot/
├── pom.xml                              # 父 POM
├── flink-cdc-spring-boot-autoconfigure/ # 自动配置模块
│   ├── pom.xml
│   └── src/main/java/com/leon/flinkcdc/
│       ├── annotation/
│       │   ├── CaptureMode.java         # 捕获模式枚举
│       │   └── CdcListener.java         # CDC 监听注解
│       ├── autoconfigure/
│       │   ├── FlinkCdcAutoConfiguration.java  # 自动配置类
│       │   └── FlinkCdcProperties.java         # 配置属性
│       ├── core/
│       │   ├── CdcEvent.java            # CDC 事件
│       │   ├── CdcEventType.java        # 事件类型枚举
│       │   ├── EntityListener.java      # 实体监听器接口
│       │   └── UpdatePair.java          # 更新前后数据对
│       └── engine/
│           ├── CdcEventBuffer.java      # 事件缓冲
│           ├── CdcEventDeserializer.java # 事件反序列化
│           ├── CdcEventRouter.java      # 事件路由
│           └── FlinkCdcEngine.java      # CDC 引擎
└── flink-cdc-spring-boot-starter/       # Starter 模块
    └── pom.xml
```

## License

Apache License 2.0
