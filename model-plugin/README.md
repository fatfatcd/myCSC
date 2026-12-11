# 模型校验插件（首阶段）

数据库模式：所有节点的 `CSC_RULES_JDBC_URL` 必须指向包含 Nacos 配置和模型规则的同一个 PostgreSQL 主库，建议设置 `connectTimeout`、`socketTimeout`。通过 `CSC_RULES_USER`、`CSC_RULES_PASSWORD` 配置只读账号，以相同的 `-Dcsc.namespace=demo` 指定受管租户。账号需对 `csc_model`、`csc_constraint` 有 SELECT 权限，并可读取 `config_info` 的 `tenant_id, group_id, data_id, content` 四列。插件在每次受管发布前读取当前规则及该配置的既有内容；查询失败、旧内容无法解析或完整 category 不匹配时拒绝覆盖。规则提交后新请求无需重启即可生效。

并发边界：此检查针对普通配置发布，插件的前置查询与 Nacos 最终写入不是同一事务。并发首次创建同一键时，两次检查都可能读到不存在；删除后重建也不保留原类别。需要严格保护时必须在写入方跨节点串行化同一键的创建、更新与删除。规则切换前应暂停并排空在途写入，否则已通过旧规则的请求仍可能在切换后落库。不要向受管租户开放未经验证的灰度、导入等入口。

独立 Maven 模块；需要 JDK 17 与 Maven。工作区根目录执行 `mvn -f model-plugin/pom.xml clean verify`，测试报告在 `model-plugin/target/surefire-reports/`。若仓库无法解析 Nacos SPI，可先从本地源码安装对应模块：`mvn -f nacos-3.3.1/pom.xml -pl plugin/config -am -Dmaven.test.skip=true install`。

在测试集群所有节点将 `target/model-plugin-0.1.0.jar` 放入 Nacos 插件目录，使用相同的示例规则文件，并设置 JVM 参数 `-Dcsc.namespace=demo -Dcsc.rules=/absolute/path/example-rules.json`。启用 `config-change:csc-model` 后确认各节点的插件实际状态。仅使用独立测试租户；快照启动时读取，更新需重启。缺少租户设置会拒绝所有经过此插件的发布。

联调：通过 HTTP 和 SDK 分别向 `demo / machine / m1` 发布 `{"category":"machine.virtual","configId":"m1","machinePort":{"type":"port","value":"443"}}`，读取并确认成功。订阅该实例后将 `443` 改为 `70000` 再发布，应失败，重读仍为 `443`，监听者不应收到非法值。再测试其他租户的普通文本配置不受影响。

文件模式仅校验静态模型，没有共享状态，不能保护既有实例类别。需要上述集群行为时请使用数据库模式。构建插件后从仓库根运行 `python3 -m integration.multi_node_it`，脚本只需 Docker 和 Python 标准库。单节点升级与 SDK 监听验证见[联调说明](../integration/README.md)。
