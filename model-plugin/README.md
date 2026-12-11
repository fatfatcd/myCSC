# 模型校验插件（首阶段）

数据库模式：为节点配置 `CSC_RULES_JDBC_URL`（PostgreSQL JDBC URL，建议设置 `connectTimeout`、`socketTimeout`）、`CSC_RULES_USER` 和 `CSC_RULES_PASSWORD`，并以 `-Dcsc.namespace=demo` 指定受管租户。数据库账号只需对 `csc_model` 和 `csc_constraint` 有 SELECT 权限。插件每次受管发布读取当前规则，不必重启；规则查询失败时拒绝发布。未配置 JDBC URL 时使用下述文件模式。单节点的构建、启用和验证方法见 [联调说明](../integration/README.md)。

独立 Maven 模块；需要 JDK 17 与 Maven。工作区根目录执行 `mvn -f model-plugin/pom.xml clean verify`，测试报告在 `model-plugin/target/surefire-reports/`。若仓库无法解析 Nacos SPI，可先从本地源码安装对应模块：`mvn -f nacos-3.3.1/pom.xml -pl plugin/config -am -Dmaven.test.skip=true install`。

在测试集群所有节点将 `target/model-plugin-0.1.0.jar` 放入 Nacos 插件目录，使用相同的示例规则文件，并设置 JVM 参数 `-Dcsc.namespace=demo -Dcsc.rules=/absolute/path/example-rules.json`。启用 `config-change:csc-model` 后确认各节点的插件实际状态。仅使用独立测试租户；快照启动时读取，更新需重启。缺少租户设置会拒绝所有经过此插件的发布。

联调：通过 HTTP 和 SDK 分别向 `demo / machine / m1` 发布 `{"category":"machine.virtual","configId":"m1","machinePort":{"type":"port","value":"443"}}`，读取并确认成功。订阅该实例后将 `443` 改为 `70000` 再发布，应失败，重读仍为 `443`，监听者不应收到非法值。再测试其他租户的普通文本配置不受影响。

单元测试覆盖 SPI 注册、切点、JSON 结构、身份字段、端口边界、字段类型、不可用规则和租户隔离；不模拟 Nacos 持久化或推送。本阶段不包含管理 API、数据库、已有实例分类不可变检查、批量导入、分类订阅或迁移。未验证的写入口不要向受管租户开放。
