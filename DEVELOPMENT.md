# 开发说明

项目基于 Nacos 3.3.1 和 PostgreSQL 16，不修改 Nacos 源码。适配层管理全局规则，服务端插件校验受管实例，Java/Python SDK 提供分类发现、读写与订阅。

## 改了哪些文件

| 文件 | 作用和效果 |
|---|---|
| [ModelPlugin.java](model-plugin/src/main/java/io/csc/model/ModelPlugin.java) | 在普通配置发布前检查受管租户的实例。核对 `configId`、根组、分类、字段类型和值。比如模型要求端口是 `1–65535`，传入 `70000` 时插件拒绝发布。 |
| [SPI 注册文件](model-plugin/src/main/resources/META-INF/services/com.alibaba.nacos.plugin.config.spi.ConfigChangePluginService)、[pom.xml](model-plugin/pom.xml) | 让 Nacos 发现插件，声明 3.3.1 SPI 依赖并打包插件。安装插件 JAR 不等于已启用插件。 |
| [example-rules.json](model-plugin/example-rules.json)、[插件说明](model-plugin/README.md) | 文件模式使用启动快照；数据库模式在发布时读取已提交规则和实例原类别。 |
| [model_update.py](adapter/model_update.py) | 比较新旧模型，通过 Nacos 管理 HTTP 接口分页找实例，只处理同租户、同分类的配置。新增字段用默认值补缺，已有值不覆盖；删除字段只移除对应值；只改默认值则不扫描、不发布。 |
| [ModelPluginTest.java](model-plugin/src/test/java/io/csc/model/ModelPluginTest.java) | 用真实的 Nacos SPI 请求和响应对象检查校验结果、切点、租户隔离和规则读取失败。不是集群测试。 |
| [test_model_update.py](adapter/test_model_update.py) | 用测试替身检查更新内容、重复执行、分类过滤、预览、维护窗口确认和摘要缺失时拒绝写入。 |

## 功能交付标准

每个功能单独验收。代码提交或推送到 GitHub 不等于功能交付。

1. 实现功能时同步提交可重复运行的测试用例。用例写明前置条件、操作和预期结果，至少覆盖正常路径及该功能关键的失败路径。
2. 自动化回归通过后，在一次性隔离环境中从实际调用入口联调，使用该功能依赖的真实组件（如启用鉴权的 Nacos 3.3.1、PostgreSQL 16、插件或 SDK），不使用业务租户。测试替身可用于回归，不能代替这一步。
3. 对照预期记录实际结果：除调用方返回值外，涉及写入时读回数据，涉及订阅时检查回调，涉及授权时验证有权限和无权限的账号。留下测试命令、环境版本和通过、失败或跳过的用例，不记录凭据。
4. 只有该功能的必测用例和真实联调均通过才标记为“已交付”。未联调记为“待联调”；失败或必测用例跳过则说明缺口，修复并重跑后再交付。

**复现入口（仓库根目录）：** 先安装 `adapter/requirements.txt`，按 [升级联调](integration/README.md) 和 [Starter 说明](starter/README.md) 构建插件及 Java 模块，再安装 `python-sdk/`。以下脚本使用 Docker 隔离环境：

| 命令 | 验证范围 |
|---|---|
| `python3 -B -m integration.model_upgrade` | 适配层回归、配置 CRUD、历史比对、回滚审计与 Java 通知、双租户升级中断重跑、字段和大小边界 |
| `python3 -B -m integration.p0_it` | 在同一隔离集群运行 Java 和 Python：写入后丢失响应、迁移期间首批和增量、管理 SDK 大小边界。先构建 Starter 并复制依赖。 |
| `python3 -B -m integration.java_sdk_it` | Java SDK 及 YAML 注册、管理发布结果、只读账号原生通知、重连、删除及退订 |
| `python3 -B -m integration.python_sdk_it` | Python SDK 读写与拒绝结果、授权及跨租户隔离、成员发现、原生回调与重连 |
| `python3 -B -m integration.multi_node_it` | 三节点成员状态、跨节点读回、新模型生效和已持久化实例禁止换类 |

## 怎么验证

统一 WSGI 入口 `adapter.admin:application` 提供登录、配置实例和全局规则管理。仅适配启用默认鉴权的 Nacos 3.3.1 + PostgreSQL 部署。登录地址 `NACOS_BASE_URL`、`CSC_NACOS_TOKEN_SECRET`（同集群的 Base64 签名密钥）和数据库 `CSC_PG_DSN` 必须指向同一个受信集群。密钥持有者具备签名能力，只通过服务端秘密配置提供；不要提交或记录密钥。数据库账号对 Nacos `users`、`roles` 只授予 SELECT，对适配层规则表授予所需读写权限；search_path 只包含受信 schema。全程使用 HTTPS。此前单独的 `adapter.login:application` 不提供这些管理路由。

**配置实例**：见 [HTTP 调用约定](SSDS.md#适配层配置接口) 和 [联调用例](integration/instance_checks.py)。`/instance?tenant=demo&category=machine.virtual&configId=vm003` 使用 POST 新增、GET 查询、PUT 修改、DELETE 删除。新增和修改传完整 JSON，修改将上次查询的 `data.digest` 放入 `casMd5` 请求头。`GET /instances` 只列举成员。适配层检查账号启用状态及 `CSC_MANAGED_TENANTS`，再用调用者的 Bearer 令牌访问 Nacos。部署时确保受管租户均在每个节点的 `csc.namespace` 中且已启用模型插件。

**历史与回滚**：上线前执行 [adapter/history.sql](adapter/history.sql)，给适配层数据库账号授予审计表 INSERT、UPDATE 和读取 `id` 的权限。审计不可用时禁止发起回滚；发布后无法确认结果或完成审计时，按原 ID 读回。接口示例见 [SSDS](SSDS.md#历史与回滚)，实际调用见 [history_checks.py](integration/history_checks.py)。

## SDK 首次接入

客户端初始化只检查参数。订阅前准备好增量回调，注册后按需等待首批。首次等待从注册时计时，默认 10 秒；空集合也是有效结果。首批包含配置列表、来源、状态和最近完整同步时间。应用取得首批后只接收差异；关闭句柄停止该订阅。

```java
try (var reader = new Reader(nacos, adapter, tenant, user, password, 5000);
     var handle = reader.subscribe("machine.virtual", this::onChange)) {
    handle.onError(this::onProblem).onStatus(this::onStatus);
    var initial = handle.getInitialConfigs(Duration.ofSeconds(10));
    runApplication(initial.configs(), handle);  // 应用自行决定等待哪些订阅及何时退出
}
```

```python
from csc_sdk import Reader, CacheOptions

cache = CacheOptions(directory='/var/lib/myapp/csc', application='myapp', environment='prod')
async with Reader(nacos, adapter, tenant, user, password, cache=cache) as reader:
    handle = await reader.subscribe('machine.virtual', on_change, on_status=on_status, on_error=on_error)
    initial = await handle.get_initial_configs(10)
    await run_application(initial.configs, handle)
```

Spring Boot 可注入 `CscAutoConfiguration.Subscriptions`，按 YAML 顺序通过 `handles()` 取得各订阅，分别等待。缓存默认启用、允许离线启动，年龄默认不限。Java 默认目录为用户主目录下 `.csc/snapshots`，Python 为工作目录下 `.csc-cache`；部署时指定应用独立的持久目录。Python 的 `max_age` 单位为秒，Java 用 `Duration`，Starter 用 `csc.cache.max-age`。`get()` 始终远程读取。

管理端新增使用 `create(category, id, fields)`，修改用 `publish(category, id, fields, digest)`，摘要来自最近一次远程读取。Java 检查 `Manager.Outcome`；Python 捕获 `Refused`、`Conflict`（`Refused` 的子类）或 `WriteUnknown`。遇到 `UNKNOWN` 先按原 ID 读回，禁止自动覆盖。

## 规则管理与测试环境

**全局模型和约束**：仅这些管理接口额外要求 `ROLE_ADMIN`。`GET /v3/admin/schema/list` 按类型名排序，`GET /v3/admin/model/list` 按分类名排序；两者均返回 `data.items/page/pageSize/hasMore`，默认从第 1 页开始，每页 50 条，最多 200 条。上传使用单个 multipart 文件 `file`，大小限制为整个请求 1 MiB。

功能 1 的存储层位于 `adapter/rules.py`：在空的 PostgreSQL 业务 schema 中先执行 `adapter/rules.sql`，再安装 `adapter/requirements.txt` 中的依赖。管理接口从已验证的身份取更新人，不从上传文件取值。

可在临时 PostgreSQL 16 数据库上设置 `CSC_TEST_PG_DSN` 后运行下方测试命令。测试仅在随机命名的 schema 内建表并在结束时清理；未设置 DSN 时数据库用例会跳过。不要使用业务库运行测试。

功能 2 的 HTTP 登录入口已单独实现为 WSGI 应用 `adapter.login:application`（从仓库根目录加载）。在提供 HTTPS 的 WSGI 部署中设置 `NACOS_BASE_URL=https://可信主机/nacos`；只允许回环 IP 使用明文 HTTP。关闭代理和服务器的请求体、令牌、查询串日志。该入口不负责业务 API 授权，不提供模型管理或 SDK 登录实现。

`POST /v3/auth/login` 接收 URL 编码表单 `username` 和 `password`，成功仅返回 `data.accessToken`、`data.tokenTtl`，无效凭据返回 401，上游不可用或响应格式不符返回 503。下面的 Python 测试会用本机临时 HTTP 服务模拟 Nacos，验证真实上游请求格式和错误映射，不等同于开启鉴权的 Nacos 集群联调。

在仓库根目录运行 Python 测试，不需要数据库或 Nacos：

```sh
python3 -B -m unittest discover -s adapter -v
```

Java 模块需要 JDK 17 和 Maven：

```sh
mvn -f model-plugin/pom.xml clean verify
```

要看更新任务会影响多少实例，先准备两个**单独的模型 JSON 文件**（包含 `category` 和字段定义，不是整个插件快照）。设置 `NACOS_ACCESS_TOKEN` 后运行：

```sh
python3 adapter/model_update.py --base-url https://server/nacos --namespace demo \
  --old model-v1.json --new model-v2.json
```

默认只预览。实际发布前要让所有节点使用新模型，暂停其他写入，并等在途请求结束。确认后才加 `--apply --writes-paused`。这个开关不会替运维停写：如果有人同时删除实例，Nacos 的 CAS 发布仍可能把它重新创建。发生部分失败时，先核对实例状态，再用原来的两个模型文件重跑；内容没变的实例会跳过。

真实登录验证使用开启默认鉴权的 Nacos 3.3.1：正确密码返回 200 和令牌，错误密码返回 401 且不含令牌。集成用例使用共享 PostgreSQL 权限库，不是生产 HTTPS 部署验收。

## 升级运行约定

`POST /v3/admin/model/update` 上传完整模型。已有数据库先执行一次 `adapter/model_jobs.sql`（新库在 `rules.sql` 后执行）。设置 `CSC_MANAGED_TENANTS` 为受管租户清单。字段变化和待执行记录在同一事务中提交；只改默认值不扫描实例。在暂停并排空其他写操作的窗口调度 `python3 -m adapter.job_runner --writes-paused`；该命令处理当前待执行记录后退出。失败后排查并使用 `--retry-failed` 重跑，所有模型和配置均成功才恢复写入。执行端需要 `CSC_PG_DSN`、`NACOS_BASE_URL` 和有相应租户权限的 `NACOS_ACCESS_TOKEN`。

数据库模式下，发布前校验不与最终写入共用同一事务。新增暂用 `NOT_EXISTS`，删除与同 ID 重建仍需外部协调。SDK 管理写通过 HTTP 检查实际业务返回值，未修改上游 gRPC 发布逻辑。生产部署需验证 TLS、日志脱敏和长时间令牌轮换；三节点规则测试不等同于生产高可用压测。

需求看 [requirements.md](requirements.md)，接口与验收用例看 [functional-design.md](functional-design.md)，架构图看 [architecture-4plus1.md](architecture-4plus1.md)。上游 Nacos 源码及压缩包不随仓库提交。
