# 开发说明

本项目在 Nacos 3.3.1 外部增加配置校验和实例更新任务，没有修改 Nacos 源码。目前有两个可以单独验证的模块，还没有把它们接成完整的配置中心。

## 改了哪些文件

| 文件 | 作用和效果 |
|---|---|
| [ModelPlugin.java](model-plugin/src/main/java/io/csc/model/ModelPlugin.java) | 在普通配置发布前检查受管租户的实例。核对 `configId`、根组、分类、字段类型和值。比如模型要求端口是 `1–65535`，传入 `70000` 时插件拒绝发布。 |
| [SPI 注册文件](model-plugin/src/main/resources/META-INF/services/com.alibaba.nacos.plugin.config.spi.ConfigChangePluginService)、[pom.xml](model-plugin/pom.xml) | 让 Nacos 发现插件，声明 3.3.1 SPI 依赖并打包插件。安装插件 JAR 不等于已启用插件。 |
| [example-rules.json](model-plugin/example-rules.json)、[插件说明](model-plugin/README.md) | 给出 `demo` 租户的模型和约束示例，以及部署、启用和验证步骤。当前插件启动时从文件读规则，不会查询 PostgreSQL。 |
| [model_update.py](adapter/model_update.py) | 比较新旧模型，通过 Nacos 管理 HTTP 接口分页找实例，只处理同租户、同分类的配置。新增字段用默认值补缺，已有值不覆盖；删除字段只移除对应值；只改默认值则不扫描、不发布。 |
| [ModelPluginTest.java](model-plugin/src/test/java/io/csc/model/ModelPluginTest.java) | 用真实的 Nacos SPI 请求和响应对象检查校验结果、切点、租户隔离和规则读取失败。不是集群测试。 |
| [test_model_update.py](adapter/test_model_update.py) | 用测试替身检查更新内容、重复执行、分类过滤、预览、维护窗口确认和摘要缺失时拒绝写入。 |

## 怎么验证

统一 WSGI 入口 `adapter.admin:application` 包含登录、约束和模型的新增、详情及列表接口。`GET /v3/admin/schema/list` 按类型名排序，`GET /v3/admin/model/list` 按分类名排序；两者均返回 `data.items/page/pageSize/hasMore`，默认从第 1 页开始，每页 50 条，最多 200 条。上传使用单个 multipart 文件 `file`，大小限制为整个请求 1 MiB。仅适配启用默认鉴权的 Nacos 3.3.1 + PostgreSQL 部署。登录地址 `NACOS_BASE_URL`、`CSC_NACOS_TOKEN_SECRET`（同集群的 Base64 签名密钥）和数据库 `CSC_PG_DSN` 必须指向同一个受信集群。密钥持有者具备签名能力，只通过服务端秘密配置提供；不要提交或记录密钥。服务端验证 Bearer 令牌后，每次请求检查账号是否启用且具有 `ROLE_ADMIN`。数据库账号对 Nacos `users`、`roles` 只授予 SELECT，对适配层规则表授予所需读写权限；search_path 只包含受信 schema。全程使用 HTTPS。此前单独的 `adapter.login:application` 不提供这些管理路由。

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

本次另用一次性、启用默认鉴权的 Nacos 3.3.1 容器验证了 WSGI 应用到真实登录接口的路径：正确密码得到 200 和令牌，错误密码得到 401 且不含令牌。未验证生产 HTTPS 部署、模型接口授权、SDK 角色隔离或 PostgreSQL 联动。

## 还没接上的部分

`POST /v3/admin/model/update` 与新增模型相同，上传完整模型文件。已有数据库先执行一次 `adapter/model_jobs.sql`（新库在 `rules.sql` 后执行）。设置 `CSC_MANAGED_TENANTS` 为逗号分隔的受管租户清单。字段变化和待执行记录在同一事务中提交；只改默认值不扫描实例。查询模型详情可查看任务状态。升级脚本必须先确保所有 Nacos 校验节点已加载目标规则，再在暂停其他写操作的窗口调度 `python3 -m adapter.job_runner --writes-paused`；该命令处理当前待执行记录后退出，不是常驻服务。失败后排查并使用 `--retry-failed` 重跑，所有模型和配置均成功才恢复写入。执行端需要 `CSC_PG_DSN`、`NACOS_BASE_URL` 和有相应租户权限的 `NACOS_ACCESS_TOKEN`。尚未交付插件规则自动刷新，因此不得把模型 HTTP 成功响应视为集群已切换规则。

插件动态读取规则表、模型变更到集群规则生效的联动、Java/Python 分类订阅和 Spring Starter 尚未交付。插件尚未检查已有实例是否被改成另一分类。已使用真实 Nacos 3.3.1 签发的令牌通过统一 WSGI 入口完成约束导入、模型创建和读回；该次验证使用 PostgreSQL 16 中的测试角色记录，不代表 Nacos 与适配层共用同一权限库的部署联调已完成。

需求看 [requirements.md](requirements.md)，接口与验收用例看 [functional-design.md](functional-design.md)，架构图看 [architecture-4plus1.md](architecture-4plus1.md)。上游 Nacos 源码及压缩包不随仓库提交。
