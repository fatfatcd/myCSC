# 配置中心：4+1 视图

先看三条路径。**改模型走适配层，发实例走 Nacos，订阅分类两边都要用。** 以下用 `machine.virtual` 分类下的一台机器 `m1` 举例。

```mermaid
flowchart LR
    Ops[运维平台] -->|① 导入端口约束和机器模型| A[适配层：管理规则、查找实例]
    A -->|保存模型和约束| R[(PostgreSQL 业务表)]
    W[管理应用] -->|② 发布 m1 的配置| N[Nacos Server：鉴权、插件校验、发布]
    N -.->|按模型校验：目标规则来源| R
    N -->|校验通过才写| D[(PostgreSQL 配置表)]
    S[开发应用的 Java 或 Python SDK] -->|③ 先问哪些实例属于 machine.virtual| A
    A -->|查询候选实例，按分类过滤| N
    S -->|再监听 m1 等已发现的实例| N
    N -->|配置变化后通知| S
```

这张图画的是需求全部实现后的调用关系。**目前插件从本地文件载入规则，不从 PostgreSQL 读模型。** 两个数据库图标表示两类表，不要求部署两套 PostgreSQL。

当前工作区有 Nacos 3.3.1 源码和 `model-plugin` 插件原型，没有已部署集群的记录。下面区分三种状态：**原生**指 Nacos 已提供；**原型**指仓库里有业务代码，不代表已通过联调；**待开发**指需求中有、仓库里还没有。业务范围见[需求](./requirements.md)，接口见[详细设计](./functional-design.md)。

## 1. 逻辑视图：谁负责校验，谁负责发布？

当前原型只扩展了“发布前校验”。Nacos 通过插件接口调用校验逻辑，不需要认识 `machine.virtual` 或 `port`。下图的虚线箭头表示接口依赖，不是调用顺序。

```mermaid
classDiagram
    class ConfigChangeAspect
    class ConfigChangePluginService {
        <<interface>>
        +execute(request, response)
    }
    class ModelPlugin
    class Rule
    ConfigChangeAspect ..> ConfigChangePluginService : 发布前调用
    ModelPlugin ..|> ConfigChangePluginService : 实现校验接口
    ModelPlugin "1" *-- "0..*" Rule : 按分类和字段保存规则
```

| 组件 | 负责什么 | 不负责什么 |
|---|---|---|
| Nacos 配置发布组件（`ConfigChangeAspect` 是插件调用点） | 通过接口取得校验结果。放行后继续原生发布；拒绝则不执行写入 | 不解释业务字段和正则 |
| 业务校验插件 `ModelPlugin` | 检查受管租户的实例身份、分类、字段类型和值；失败时在 `response` 中写入原因 | 不鉴权、不写配置、不推送通知 |
| 插件内的字段规则 `Rule` | 保存字段类型和编译后的正则，供插件匹配完整字段值 | 不是独立服务，不提供管理接口 |

例如，`machinePort` 填 `"70000"` 时，插件报告该字段非法，Nacos 保留旧配置。当前插件在启动时读取本地规则文件；上方总览中的规则管理、数据库读写和分类发现不属于这个原型。

## 2. 开发视图：代码放在哪里？

```mermaid
flowchart TB
    Starter[待开发：Spring Boot Starter] -->|代注册订阅| J[待开发：Java 薄 SDK]
    J --> JC[原生：Nacos Java Client]
    Py[待开发：Python 薄 SDK] --> PC[依赖：Nacos Python Client]
    J -->|发现实例| A[待开发：适配层 HTTP 服务]
    Py -->|发现实例| A
    A -->|分页枚举候选配置| MC[原生：Nacos 运维客户端]
    P[原型：model-plugin] -->|实现| SPI[原生：ConfigChangePluginService]
    UT[已有：ModelPluginTest] --> P
```

两种 SDK 都支持手动订阅。Starter 只调用 Java SDK，不另写分类匹配逻辑。管理档可写，开发档只读，最终由服务端凭据决定权限。插件代码和测试在 [`model-plugin/`](./model-plugin/README.md)，不需要改上游源码。

## 3. 进程视图：一次发布怎么执行？

```mermaid
sequenceDiagram
    participant W as 有写权限的客户端
    participant N as Nacos 服务端
    participant P as 同进程 Before 插件
    participant L as 已注册的监听客户端
    W->>N: 发布完整实例
    N->>N: 检查租户与组写权限
    alt 无权限
        N-->>W: 拒绝请求
    else 有权限
        N->>P: 同步校验身份字段、类型和值
        Note over P: 原型读取启动时载入的规则快照
        P-->>N: 放行或拒绝
        alt 不符合模型或规则不可用
            N-->>W: 发布失败，保留旧值
        else 校验通过且发布成功
            N->>N: 持久化实例
            N-->>W: 发布成功
            N--)L: 异步通知变更
            L->>N: 读取当前值
        end
    end
```

发布不等待订阅回调完成。目标设计另有两个后台动作：SDK 定时发现新增或删除的实例；适配层在模型字段增删后逐个迁移旧实例。后者不能直接上线：3.3.1 外部数据库的 `insertOrUpdateCas` 在目标不存在时会尝试新增。未解决并发删除问题前，不启用自动迁移。

## 4. 物理视图：部署时分别跑在哪里？

```mermaid
flowchart LR
    App[应用进程：Java 或 Python] -->|gRPC 发布、读取、监听| N
    App -.->|HTTP 分类发现，待开发| A
    Ops[运维平台] -.->|HTTP 模型与约束管理| A[适配层进程：待开发]
    subgraph Cluster[Nacos 3.3.1 集群：每个节点配置相同]
        N[Nacos Server JVM] --> P[进程内加载 model-plugin JAR]
        F[节点本地规则快照] -->|启动时读取，原型| P
    end
    subgraph PG[目标外部数据库：PostgreSQL]
        C[(Nacos 配置表)]
        R[(业务表：模型、约束、迁移任务)]
    end
    N -->|原生持久化| C
    A -.->|读写业务表，待开发| R
    P -.->|读取规则，拟替代本地快照| R
    A -.->|通过 Nacos 接口发现或重新发布实例| N
```

这是部署方式，不是现网拓扑。插件不是单独的 HTTP 服务。当前每个节点需要相同的 JAR、启用状态和规则文件；接入 PG 后也不能假设插件自动拥有 Nacos 的数据库连接。适配层不直接改 Nacos 配置表。

## +1. 场景视图：先订阅，再新增实例

```mermaid
sequenceDiagram
    actor U as 开发应用
    participant S as Java 或 Python SDK
    participant A as 适配层发现接口
    actor W as 管理应用
    participant N as Nacos 与校验插件
    U->>S: 订阅 machine.virtual
    S->>A: 查询本租户可读且匹配的实例
    A-->>S: 空列表，订阅保持有效
    W->>N: 发布 m1，端口 443
    N-->>W: 校验通过，发布成功
    S->>A: 下一次刷新成员清单
    A-->>S: 新成员 m1
    S->>N: 先监听 m1，再读取当前内容
    S-->>U: UPSERT m1，端口 443
    W->>N: 将 m1 的端口改为 70000
    N-->>W: 拒绝发布
    Note over U,N: m1 仍为 443，应用不会收到非法值
    W->>N: 删除 m1
    S->>N: 收到变化后确认 m1 已不存在
    S-->>U: DELETE m1
```

这是两种语言都要跑通的验收场景，不是已有测试结果。空列表代表这次查询成功但没有成员；超时代表这次查询失败，不能据此发 `DELETE`。分类订阅交付当前状态，不保证记录两次刷新之间每一步变化。
