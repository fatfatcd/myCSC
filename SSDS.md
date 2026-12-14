# CSC 配置中心与应用 SDK｜需求与详细设计

**SSDS · 首版审核稿**　[模型和约束管理](#04-模型和约束管理) · [配置订阅和管理](#05-配置订阅和管理) · [设计决策](#设计决策) · [验收索引](#验收索引)

CSC 基于原版 Nacos 提供两类业务功能。**模型和约束管理**定义全局规则，例如虚拟机配置必须包含哪些字段、端口可以取哪些值。**配置订阅和管理**面向租户内的具体配置。应用订阅虚拟机分类后，先取得当前配置；管理方修改 `vm003` 的端口时，应用再收到这台虚拟机的新配置。

> **阅读约定**　正文描述首版目标行为。已确认表示选定了方案；已实现、已实测和暂缓的范围见[交付边界](#交付边界)。接口名为示例，Java 和 Python 应提供相同的业务语义。

## 阅读导航

| 章节 | 核心问题 | 主要内容 |
|---|---|---|
| [01　总体设计](#01-总体设计) | 各组件如何协作？ | 组件职责、数据流、部署与一致性 |
| [02　核心概念与资源映射](#02-核心概念与资源映射) | 一条配置由什么定义、如何定位？ | 约束、模型、实例、租户与 Nacos 标识 |
| [03　身份与权限](#03-身份与权限) | 谁能读写配置、谁能修改规则？ | 登录、角色、授权范围 |
| [04　模型和约束管理](#04-模型和约束管理) | 如何定义规则并更新已有配置？ | [导入约束](#导入约束) · [创建模型](#创建父子模型) · [修改模型](#修改模型) · [更新已有配置](#模型变更后自动更新已有配置) |
| [05　配置订阅和管理](#05-配置订阅和管理) | 应用如何接收配置，管理方如何维护配置？ | [SDK 启动流程图](#sdk-启动流程) · [分类订阅](#分类订阅) · [增删改查](#配置增删改查) · [并发写入](#并发写入) · [回滚](#历史与回滚) |
| [06　SDK 运行与故障恢复](#06-sdk-运行与故障恢复) | 断网、重启、撤权或回调失败时如何处理？ | [缓存与快照](#缓存与快照设计) · [离线恢复](#离线启动与恢复对账) · [断线与撤权](#断线与权限变化) · [回调与资源回收](#回调与业务生效) · [状态](#订阅状态与错误通知) |
| [07　验收与限制](#07-验收与限制) | 如何验证方案，哪些问题仍未解决？ | [验收索引](#验收索引) · [交付边界](#交付边界) · [暂缓事项](#暂缓事项) |

## 01 总体设计

**Nacos Server 是配置实例的唯一权威源。** 管理方可通过适配层 HTTP 或管理 SDK 增删改查配置。适配层还管理模型和约束，在升级时批量更新已有配置。新增和修改由 Nacos 服务端插件统一校验，删除前核对目标身份和权限。CSC 不修改 Nacos Server 源码。

```mermaid
flowchart TB
    Ops[运维脚本] -->|管理约束和模型| Admin
    App[业务应用] --> SDK[Java / Python SDK]
    subgraph Adapter[适配层]
        Admin[模型和约束 API]
        Instance[配置增删改查 /instance]
        Update[批量更新已有配置]
        Find[分类发现 GET /instances]
    end
    Ops -->|管理配置| Instance
    Instance -->|以调用者身份访问| Entry
    SDK -->|分页查询成员| Find
    Find -->|按调用者权限查询| Entry
    SDK -->|HTTP 读写、gRPC 监听| Entry
    Ops -->|升级时调用| Update
    Update -->|读回与条件发布| Entry
    subgraph Nacos[Nacos 3.3.1 集群]
        Entry[原生入口与鉴权] -->|新增或修改| Check[Before 插件：校验模型与字段约束]
        Check -->|通过| Save[条件检查与持久化]
        Check -->|规则不可用或不合规| Reject[拒绝写入，不通知]
        Entry -->|删除：调用方已核对分类与 ID| Delete[检查写权限后删除]
        Delete -->|删除成功| Watch
        Entry -->|查询与监听| Watch[读取与通知]
        Save -->|保存成功| Watch
    end
    Admin --> Rules[(PostgreSQL 模型、约束与更新记录)]
    Update -->|读取模型变化、记录结果| Rules
    Check -->|按完整分类读取模型和约束| Rules
    Delete --> Config
    Save --> Config[(Nacos 配置表)]
    Watch -.->|实例变更通知| SDK
```

| 组件 | 负责的工作 | 边界 |
|---|---|---|
| Nacos Server | 账号、租户和组权限，实例存储、历史、删除及通知 | 沿用原生认证与配置接口 |
| 模型插件 | 每个节点通过 SPI 启用相同的发布前校验 | 不自行保存或推送配置；读、删不经过发布校验 |
| 适配层 | 以调用者身份转发配置增删改查、分类发现、登录转发、管理约束与模型、批量更新已有配置 | 不直接写 Nacos 配置表，不另建实例索引 |
| Java / Python SDK | 复用官方客户端，封装发现、读写、监听、快照和重连 | 不提供模型管理，不持有数据库凭据 |
| 业务应用 | 验证配置、建立连接、切换资源、决定何时对外服务 | 业务连接失败不等于配置交付失败 |

### 部署与一致性

- **接入（D5）**：生产只配置一个 Nacos Kubernetes Service 地址。HTTP 或 gRPC 断开后，通过原地址重连。SDK 不维护后端节点列表。适配层有独立的访问地址。
- **一致性**：更新单位是单个实例。网络恢复、权限有效且配置趋于稳定后，SDK 通过重新发现和读回与服务端达成最终一致。首批完整指成员取齐，不承诺跨实例原子快照或重放每个中间版本。
- **依赖**：Java 使用官方客户端底层 RPC，Python 使用官方客户端内部监听接口。升级依赖时回归认证、授权、重连、退订和关闭。

## 02 核心概念与资源映射

### 约束、模型与配置实例

以一台虚拟机的端口为例，三者分别回答“值是否合法”“必须有哪些字段”和“这台机器实际用什么值”。

| 对象 | 作用范围 | 示例 |
|---|---|---|
| 约束 | 全局 | `port` 定义合法端口的取值范围。 |
| 模型 | 全局 | `machine.virtual` 要求提供 `machineId`、`machineIp`、`machinePort`。其中 `machinePort` 引用 `port` 约束，默认值为 `"443"`。 |
| 配置实例 | 租户内 | `demo` 租户的 `vm003` 使用该模型，端口可以从 `"443"` 改为 `"8443"`。 |

修改 `vm003` 的端口只影响这一台机器。给所有虚拟机增加 `zone` 字段则需要修改模型，再更新使用该模型的已有配置。

### 资源如何定位

| 业务字段 | Nacos 映射 | 示例及规则 |
|---|---|---|
| `tenant` | `namespaceId` | `demo`。模型和约束全局共享，实例按租户隔离。 |
| `category` | 根分类映射到 `groupName` | `machine.virtual` 与 `machine` 同属 `machine` 组；正文保留完整分类。 |
| `configId` | `dataId` | `vm003`。同一租户、同一组内唯一；迁移和重试沿用原 ID。 |

例如，`demo` 租户下的 `machine.virtual/vm003` 在 Nacos 中由 `namespaceId=demo`、`groupName=machine`、`dataId=vm003` 定位。正文保留完整分类，用于选择模型、校验和过滤订阅。

## 03 身份与权限

### 授权原则：沿用 Nacos RBAC

首版启用 Nacos 默认鉴权插件，沿用其基于角色的访问控制（RBAC）。用户、角色和权限统一在 Nacos 中管理，CSC 不另建账号和角色体系。登录确认调用者身份；执行操作时，服务端根据账号所属角色、目标资源和操作类型判断是否允许访问。

### 操作权限

| 操作 | 调用入口 | 谁检查权限、检查什么 |
|---|---|---|
| 读取配置、监听实例 | 两档 SDK；读取也可用适配层 `GET /instance` 或原生 HTTP | Nacos 检查调用者对目标租户和组的读权限。 |
| 按分类列举成员 | 两档 SDK 或适配层 `GET /instances` | 适配层检查账号已启用、租户在受管范围内，再以调用者身份查询 Nacos。只返回可读且分类匹配的成员。 |
| 发布、删除配置 | 适配层 `/instance`、管理档 SDK 或 Nacos 原生 HTTP | Nacos 检查租户和组的写权限。新增、修改还须通过模型与约束校验。通过适配层或 SDK 读回后修改、删除还需读权限。 |
| 管理模型、约束及查询更新状态 | 适配层 `/v3/admin/model/*`、`/v3/admin/schema/*` | 这些是 CSC 的全局管理接口。适配层校验 Nacos 令牌，并检查账号已启用且具有 Nacos 的 `ROLE_ADMIN` 角色。实例写权限不等于全局管理权限。 |

**SDK 档位只决定提供哪些方法，不授予权限。** 例如，某账号仅有 `demo` 租户下 `machine` 组的读权限，可以订阅 `machine.virtual`，即使换用管理档 SDK 也不能修改 `vm003`。`machine` 和 `machine.virtual` 同属一个组，首版不为子分类单独授权。

### 两种登录入口

```mermaid
sequenceDiagram
    actor O as 运维脚本
    participant A as 适配层
    participant N as Nacos
    participant S as SDK
    actor B as 业务应用
    O->>A: HTTPS POST /v3/auth/login
    A->>N: POST /nacos/v3/auth/user/login
    N-->>A: 认证结果
    A-->>O: 成功返回令牌与有效期，失败返回错误
    O->>A: 携带令牌调用管理接口
    A->>A: 检查令牌、账号启用状态和 ROLE_ADMIN 角色
    B->>S: 创建客户端，绑定服务地址、凭据和租户
    S-->>B: 仅校验本地参数
    B->>S: 首次订阅或读写
    S->>N: 原生认证并复用连接
    N-->>S: 认证结果
    S->>N: 请求读取或发布配置
    N->>N: 按 RBAC 检查目标租户、组及操作权限
    N-->>S: 返回操作结果或拒绝访问
```

**HTTP**：向适配层提交表单 `username`、`password`，不传 `tenant`。适配层转交 Nacos 认证，不保存密码、不另发令牌。成功响应示例：

```json
{"data":{"accessToken":"<token>","tokenTtl":18000}}
```

`tokenTtl` 单位为秒，以实际返回为准。后续适配层请求使用 `Authorization: Bearer <accessToken>`。缺少参数返回 400，凭据错误返回 401，认证服务不可用返回 503；失败不返回令牌。口令和令牌不写入 URL 或日志。

**SDK**：应用无须调用适配层登录接口。SDK 按需向 Nacos 登录并更新令牌，不降级为匿名访问。认证失败、权限不足与网络暂时不可用分别处理，见[故障处理表](#断线与权限变化)。

## 04 模型和约束管理

全局运维人员通过适配层 HTTP 接口管理规则。首次部署时，先导入字段约束，再创建父模型和子模型。以后修改模型时，只有增删字段才需要批量更新已有配置。模型中的 `value` 是默认值，实例中的 `value` 是实际业务值。Excel 转换脚本不在首版范围内。

| 操作对象 | 功能时序图 |
|---|---|
| 约束 | [批量导入](#导入约束) · [查询详情与列表](#查询约束) |
| 模型 | [创建父子模型](#创建父子模型) · [修改模型](#修改模型) · [更新已有配置](#模型变更后自动更新已有配置) · [查询模型与更新结果](#查询模型和配置更新结果) |
| 首版限制 | [删除模型或约束](#删除模型或约束暂时不实现) |

以下 HTTP 请求均携带运维令牌。适配层先校验身份和全局运维权限，令牌无效返回 `401`，权限不足返回 `403`。图中从鉴权通过后开始说明业务处理。

### 导入约束

调用 `POST /v3/admin/schema/add` 上传约束文件。`pattern` 必填，匹配完整字符串；`description` 可省略，默认为空字符串。本例的端口规则允许 `0` 至 `65535`，实际范围由导入的规则决定。

```json
{
  "string": {"pattern": "^.*$"},
  "ipv4": {
    "pattern": "^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])$"
  },
  "port": {
    "pattern": "^(6553[0-5]|655[0-2][0-9]|65[0-4][0-9]{2}|6[0-4][0-9]{3}|[1-5][0-9]{4}|[1-9][0-9]{0,3}|0)$",
    "description": "十进制端口字符串"
  }
}
```

适配层先检查权限、文件内重复键并编译全部正则，再在同一事务中插入。非法正则、文件内重名或库中已有同名类型都使整批失败。首版不覆盖、修改或删除已有约束；需并存两种规则时使用不同类型名。

```mermaid
sequenceDiagram
    actor O as 运维脚本
    participant A as 适配层
    participant D as PostgreSQL
    O->>A: POST /v3/admin/schema/add（约束文件）
    A->>A: 检查重复键，编译全部正则
    alt 文件格式或正则有误
        A-->>O: 400，整批不写入
    else 文件有效
        A->>D: 在同一事务中插入所有类型
        alt 已有同名类型
            D-->>A: 唯一键冲突，整批回滚
            A-->>O: 409，已有约束不变
        else 全部写入成功
            D-->>A: 提交成功
            A-->>O: 201，返回新增类型名列表 types
        end
    end
```

### 查询约束

运维可以直接查看 `port` 的取值规则，也可以分页查找可用于建模的字段类型。

```mermaid
sequenceDiagram
    actor O as 运维脚本
    participant A as 适配层
    participant D as PostgreSQL
    alt 按类型名查详情
        O->>A: GET /v3/admin/schema/get?type=port
        A->>D: 按 type 查询约束
        D-->>A: 匹配的约束或未找到
        A-->>O: 200，返回 type、pattern、description；未找到返回 404
    else 分页查列表
        O->>A: GET /v3/admin/schema/list（page、pageSize）
        A->>D: 按类型名排序并分页读取
        D-->>A: 当前页约束及是否还有下一页
        A-->>O: 200，返回 items、page、pageSize、hasMore
    end
```

### 创建父子模型

先调用 `POST /v3/admin/model/add` 创建父模型 `machine`，定义子模型可以选取的字段：

```json
{
  "category": "machine",
  "machineId": {"type": "string", "value": "machine001"},
  "machineIp": {"type": "ipv4", "value": "192.0.2.10"},
  "machinePort": {"type": "port", "value": "443"},
  "provider": {"type": "string", "value": "provider1"}
}
```

再通过同一接口创建子模型 `machine.virtual`。该模型只选取三个字段，发布虚拟机配置时三个字段都要提供：

```json
{
  "category": "machine.virtual",
  "machineId": {"type": "string", "value": "vm001"},
  "machineIp": {"type": "ipv4", "value": "192.0.2.10"},
  "machinePort": {"type": "port", "value": "443"}
}
```

1. `category`、`configId` 是保留名。以分类最后一个点号推导直接父模型；以第一个点号前的根分类确定 Nacos 组。
2. 子模型字段必须来自父模型且类型相同。所有类型必须已定义，默认值必须通过对应约束。校验失败指出字段和原因，不保存模型。
3. 父模型新增字段不自动改变子模型；父模型不能删除子模型仍使用的字段。首版不支持删除模型、改模型名、原地改字段类型或自动重命名。换字段时先加新字段、迁移值，再删旧字段。

```mermaid
sequenceDiagram
    actor O as 运维脚本
    participant A as 适配层
    participant D as PostgreSQL
    loop 先提交 machine，成功后再提交 machine.virtual
        O->>A: POST /v3/admin/model/add（单个完整模型）
        A->>D: 在事务中锁定同根模型，读取引用的约束
        D-->>A: 字段类型和取值规则
        opt 创建子模型
            A->>D: 查询直接父模型 machine
            D-->>A: 父模型字段或未找到
            A->>A: 核对父模型存在、字段子集和同名字段类型
        end
        A->>A: 检查字段定义及默认值
        alt 校验失败
            A-->>O: 400，不保存本次提交的模型
        else 校验通过
            A->>D: 新增模型，初始版本为 1
            D-->>A: 提交成功或分类已存在
            A-->>O: 201，返回版本 1 和 migration=null；重名返回 409
        end
    end
```

### 修改模型

**保存新模型后，还要把字段变化应用到 Nacos 中已有的配置。** 运维上传完整新模型。适配层串行处理同根模型的修改，校验父子关系和约束后递增版本。若有字段增删，适配层在保存模型的同一事务中写入一条更新记录。已有配置更新完成前，不接受对该模型的下一次修改。

| 变化 | 存量实例处理 | 是否重新发布 |
|---|---|---|
| 新增 `zone`，默认 `east` | 只补缺失值，已有 `west` 则保留 | 仅发布发生变化的实例 |
| 删除 `machinePort` | 移除该字段及其值，其他字段不动 | 仅发布发生变化的实例 |
| 仅把默认值改成 `west` | 保留所有实例原值 | 无须批量更新，不发布 |

例如要给 `machine.virtual` 增加 `zone`，先确保父模型 `machine` 已包含同类型字段，再上传完整子模型。下面的 `$TOKEN`、`$ADAPTER` 由运行环境提供。

```sh
curl -H "Authorization: Bearer $TOKEN" \
  -F file=@model-v2.json "$ADAPTER/v3/admin/model/update"
```

```json
{"data":{"category":"machine.virtual","version":2,"migration":{"targetVersion":2,"status":"PENDING","lastError":null}}}
```

```mermaid
sequenceDiagram
    actor O as 运维脚本
    participant A as 适配层
    participant D as PostgreSQL
    O->>A: POST /v3/admin/model/update（完整新模型）
    A->>D: 锁定同根模型，查询当前版本、父子模型、约束及更新记录
    D-->>A: 返回当前定义和更新状态
    A->>A: 校验字段和默认值，比较新旧模型
    alt 模型不存在或字段定义非法
        A-->>O: 404 或 400，不保存
    else 上次更新未完成或待删字段仍被子模型使用
        A-->>O: 409，保留当前版本
    else 没有增删字段
        A->>D: 保存新版本
        D-->>A: 提交成功
        A-->>O: 200，返回新版本和 migration=null
    else 新增或删除字段
        A->>D: 在同一事务保存新版本和一条配置更新记录
        D-->>A: 提交成功
        A-->>O: 200，返回新版本和 migration.status=PENDING
        Note over O,A: 模型已保存，Nacos 中的已有配置仍待更新
    end
```

### 模型变更后自动更新已有配置

例如，`machine.virtual` 新增 `zone`，默认值为 `east`。模型保存后，运维升级脚本调用适配层的批量更新程序：

1. **找配置**：逐个受管租户分页读取 Nacos 配置，只处理 `category` 正好是 `machine.virtual` 的实例。
2. **按需修改**：给缺少 `zone` 的实例补上 `east`。已有值保持不变，已删除的实例不重建。
3. **发布变化**：只对改过的实例，带上读取时的 MD5 重新发布。Nacos 校验并保存后通知订阅方。缺少摘要或发布失败时不改用无条件覆盖。

```mermaid
sequenceDiagram
    actor O as 运维升级脚本
    participant B as 批量更新程序
    participant D as PostgreSQL
    participant N as Nacos
    participant S as 订阅应用 SDK
    O->>B: 暂停常规写入并等在途写入结束后，执行批量更新
    B->>D: 读取本次更新记录
    D-->>B: 新旧模型和受管租户列表
    loop 逐个受管租户
        B->>N: 分页列出对应组的配置
        N-->>B: 返回配置标识
        loop 逐条检查
            B->>N: 读取当前正文和 MD5
            N-->>B: 返回配置内容及摘要
            B->>B: 核对完整分类，计算字段变化
            opt 分类匹配且内容需要改变
                B->>N: 携带旧 MD5 发布完整配置
                N-->>B: 返回发布结果
                opt 保存成功
                    N-->>S: 通知该实例发生变化
                end
            end
        end
    end
    alt 所有租户均处理成功
        B->>D: 记录 SUCCEEDED
        B-->>O: 本次更新完成
    else 途中读取或发布失败
        B->>D: 记录 FAILED 和 lastError
        B-->>O: 报告失败，保持停写，修复后重跑
    end
```

**中途失败怎么办？** 假设 15 台虚拟机中有 5 台已更新，此时 Nacos 不可用。服务恢复后，运维重跑批量更新程序即可。程序重新读取全部 15 份配置，跳过已有 `zone` 的 5 份，只更新剩下 10 份。无需回滚或重新上传模型。

**如何判断更新完成？** 哪些实例还要改，读回配置就能判断。现有 PostgreSQL 中每个涉及字段增删的模型版本只记一条，保留新旧模型和租户范围，方便中断后重跑。所有受管租户都处理成功，才标记本次更新成功。

#### 升级期间的读写边界

- **写入**：大版本升级前，运维脚本等在途写入和删除结束。期间只执行升级所需写操作。所有相关模型及受影响实例都更新成功后，才恢复常规 HTTP 和管理 SDK 写入、删除。失败或中断时继续停写。这是运维约定，不增加接口锁，原因见[删除并发风险](#删除并发风险)。
- **读取与订阅（D6）**：允许新旧结构共存。若 15 台虚拟机中仅 5 台已有 `zone`，在线首批仍交付 15 台，只有这 5 台含新字段。SDK 不等待迁移，不自行补值。继续迁移后，只对其余发生变化的实例发 `UPSERT`。

### 查询模型和配置更新结果

列表用于查找模型和版本。要确认 `machine.virtual` 的已有配置是否全部更新，需查询该模型的详情。

```mermaid
sequenceDiagram
    actor O as 运维脚本
    participant A as 适配层
    participant D as PostgreSQL
    alt 查询模型详情及更新结果
        O->>A: GET /v3/admin/model/get?category=machine.virtual
        A->>D: 查询模型及当前版本对应的更新记录
        D-->>A: 模型与更新结果，或未找到模型
        A-->>O: 200，返回 model、version、migration；模型不存在返回 404
    else 分页查询模型列表
        O->>A: GET /v3/admin/model/list（page、pageSize）
        A->>D: 按分类排序并分页读取
        D-->>A: 当前页分类和版本及是否还有下一页
        A-->>O: 200，返回分页结果，每项含 category 和 version
    end
```

无需更新时 `migration` 为 `null`。当前实现中，`PENDING` 表示尚未写入最终结果（包括正在处理），`SUCCEEDED` 表示全部成功，`FAILED` 表示失败，原因见 `lastError`。

### 删除模型或约束（暂时不实现）

首版保留两个删除接口，均不执行删除。删除单个配置实例见[删除配置](#删除配置)。

```mermaid
sequenceDiagram
    actor O as 运维脚本
    participant A as 适配层
    alt 删除模型
        O->>A: POST /v3/admin/model/delete
    else 删除约束
        O->>A: POST /v3/admin/schema/delete
    end
    A-->>O: 501 NOT_SUPPORTED，不修改模型、约束或已有配置
```

### 适配层管理接口

以下路径均需全局运维权限，不传租户。上传使用 `multipart/form-data` 的 `file` 字段，GET 参数放查询串。成功响应为 `{"data": ...}`，表中列出 `data` 的内容。

| 方法与路径 | 入参 | 成功结果 |
|---|---|---|
| `POST /v3/admin/schema/add` | `file`，约束 JSON | 201 · `{types:[...]}` |
| `GET /v3/admin/schema/get` | `type` | 200 · `{type,pattern,description}` |
| `GET /v3/admin/schema/list` | 可选 `page,pageSize` | 200 · 按类型名排序，列表项同详情 |
| `POST /v3/admin/model/add` | `file`，完整模型 | 201 · `{category,version:1,migration:null}` |
| `POST /v3/admin/model/update` | `file`，完整新模型，无须传版本号 | 200 · `{category,version,migration}` |
| `GET /v3/admin/model/get` | `category` | 200 · `{model,version,migration}`，`model` 同上传格式 |
| `GET /v3/admin/model/list` | 可选 `page,pageSize` | 200 · 按分类排序，列表项为 `{category,version}` |
| `POST /v3/admin/schema/delete`、`POST /v3/admin/model/delete` | 首版不接受删除 | 501 · `NOT_SUPPORTED`，不写库 |

适配层列表统一返回 `{items,page,pageSize,hasMore}`。页码从 1 开始，`pageSize` 默认 50，范围 1～200。空页返回 `items: []`。失败响应见[适配层错误码](#适配层错误码)。

### PostgreSQL 数据设计

| 记录 | 唯一标识 | 核心内容 |
|---|---|---|
| 全局约束 `csc_constraint` | `type` | `pattern`、`description`、`updated_by`、`updated_at` |
| 全局模型 `csc_model` | `category` | `parent_category`、`fields`（JSONB）、递增 `version`、`updated_by`、`updated_at` |
| 配置更新记录 `csc_model_job` | 完整分类、目标版本 | 新旧模型、受管租户列表、更新状态、最近错误 |

主模型的 `parent_category` 为空。每个模型一行，`fields` 保存类型和默认值。服务端记录最近成功写入的认证账号和时间（`timestamptz`），失败不修改原值。插件使用只读连接查询规则。

## 05 配置订阅和管理

沿用[第 04 章](#04-模型和约束管理)定义的 `machine.virtual` 模型。假设租户 `demo` 已有 `vm001` 和 `vm002` 两条配置。应用订阅这个分类后，先取得这两条配置；随后管理方新增、修改和删除 `vm003`，应用通过同一个订阅接收变化。

| 阅读视角 | 流程与时序图 |
|---|---|
| 应用启动 | [SDK 启动流程图](#sdk-启动流程) · [手动与自动注册](#三种接入方式) · [首次交付](#首次交付) |
| 订阅运行 | [成员发现](#成员发现) · [增量通知与退订](#增量通知与退订) |
| 配置管理 | [新增](#新增配置) · [查询](#查询配置) · [修改](#修改配置) · [删除](#删除配置) |
| 写入与回滚 | [发布校验](#发布校验) · [并发写入](#并发写入) · [历史与回滚](#历史与回滚) |

### 分类订阅

#### 成员发现

应用只需指定分类，不必提前知道每个 `configId`。管理档和开发档共用订阅逻辑。`GET /instances` 使用调用者身份，先按权限和实际 `category` 过滤，再按 `group,dataId` 排序分页，每项只返回 `{category,group,dataId}`。

| `selector` | 含义 | 例子 |
|---|---|---|
| `machine.virtual` | 精确匹配完整分类 | 不包含同组父分类 `machine` |
| `machine*` | 非空前缀，末尾只有一个 `*` | 包含 `machine`、`machine.virtual` 和 `machineRoom`，不能只扫描一个组 |

SDK 通过分页发现成员，通过原生 gRPC 接收已监听实例的变化，再读回当前内容。扫描失败返回错误，不以部分清单报成功。分页未完成时不依据缺失项判断删除。完整分页也可能过滤无权读取的成员，对消失的已知成员须按原 ID 直接读回：Nacos `20004` 才确认不存在，明确拒绝按撤权处理。两次发现之间新增又删除的实例可能不可见。

```mermaid
sequenceDiagram
    participant S as 应用 SDK
    participant A as 适配层
    participant N as Nacos
    loop 从第一页开始，直到 hasMore 为 false
        S->>A: GET /instances（tenant、selector、page、pageSize）
        A->>N: 按调用者权限分页查询候选组和实例详情
        N-->>A: 返回可读的候选配置
        A->>A: 按完整分类过滤、排序并分页
        alt 本页查询成功
            A-->>S: 返回成员标识和 hasMore
        else 扫描失败
            A-->>S: 返回错误
            S->>S: 本轮清单不可用，不据此判定删除
        end
    end
    opt 全部分页成功
        S->>S: 合并去重，得到本轮可读成员
    end
```

#### 三种接入方式

| 入口 | 注册 | 首次取得结果 | 退出 |
|---|---|---|---|
| Java | `handle = subscribe(selector, callback)` | `handle.getInitialConfigs(timeout)` | `unsubscribe(handle)` 或关闭句柄 |
| Python | 手动注册并保留句柄 | `await handle.get_initial_configs(timeout)` | 取消订阅并释放任务 |
| Spring Boot Starter | Bean 就绪后按 YAML 注册 Java 订阅 | 应用按订阅分别取得结果，暂不增加 `required` | Spring 容器关闭时取消订阅 |

Starter 订阅配置片段（服务地址、租户和凭据另行提供）：

```yaml
csc:
  enabled: true
  subscriptions:
    - selector: 'machine.virtual'
      callback: machineHandler
```

`callback` 指向 Spring Bean，缺失时报告配置错误。不同实例的同名字段不合并为同一个 Spring 属性。Python 使用自己的客户端，无须 Java 服务。

```mermaid
sequenceDiagram
    actor B as 业务应用
    participant T as Spring Boot Starter
    participant S as 应用 SDK
    alt Java 或 Python 手动注册
        B->>S: subscribe(selector, callback)
        S-->>B: 返回订阅句柄
    else Spring Boot 自动注册
        B->>T: 启动容器，加载订阅配置
        T->>T: 按 callback 查找回调 Bean
        alt 找到回调 Bean
            T->>S: 调用 Java subscribe
            S-->>T: 返回订阅句柄
            T-->>B: 提供对应订阅的首批结果获取入口
        else 未找到回调 Bean
            T-->>B: 报告配置错误
        end
    end
```

#### SDK 启动流程

下图以应用启动时等待**一个订阅**为例。创建客户端时只校验本地参数。调用 `subscribe()` 后，SDK 立即开始加载；应用何时调用等待接口，不影响计时起点。多个订阅各自计时，应用选择等待哪些订阅。

**客户端参数检查**只看必填项和取值格式：

| 参数 | 本地检查 |
|---|---|
| `nacos`、`adapter` | Nacos 和适配层的地址均须使用 HTTP 或 HTTPS，包含主机名或 IP，不在地址中携带账号、密码、查询串或片段。 |
| `tenant`、`username`、`password` | 租户标识、用户名和密码均须提供，不能是空字符串或全空白。 |
| 刷新间隔 | 必须大于 0。Java 和 Starter 在创建客户端时检查 `refreshMillis`（毫秒）；Python 在注册订阅时检查 `refresh`（秒）。 |

`selector` 和 `callback` 在注册订阅时检查。地址格式正确不代表服务可达，填写了用户名和密码也不代表认证成功。按首版目标，首次订阅或读写时才联网确认身份和操作权限。

```mermaid
flowchart TD
    Start([创建 SDK 客户端]) --> Params{客户端必填项齐全<br/>且格式正确？}
    Params -->|否| Invalid[返回参数错误]
    Params -->|是| Client[返回客户端，暂不联网]
    Client --> Sub[注册订阅并返回句柄<br/>开始计时，默认 10 秒]
    Sub --> Load[按需登录建连，分页发现成员<br/>逐个先监听再读取]
    Load --> Result{本轮加载结果}
    Result -->|完整集合，允许为空| Online[一次交付 SERVER 结果<br/>更新内存及已启用的快照]
    Result -->|明确拒绝或内容非法| Refused[立即报错，不使用快照]
    Result -->|临时故障| Cache{允许离线启动且能在限时内<br/>验证整份快照？}
    Cache -->|是| Offline[立即交付 CACHE 结果<br/>状态为 DEGRADED]
    Cache -->|否| Budget{还有剩余时间？}
    Budget -->|是| Retry[在剩余时间内重试]
    Retry --> Load
    Budget -->|否| Timeout[报告首次加载超时]
    Online --> Ready([应用取得完整集合])
    Offline --> Ready
    Offline -.-> Recover[后台重连并对账<br/>恢复后只通知差异]
    Refused --> Fail([应用处理启动失败])
    Timeout --> Fail
```

首次加载不会用旧快照补齐部分在线结果，也不会因等待业务连接而延长时限。快照的保存、校验和恢复规则见[缓存与快照设计](#缓存与快照设计)。

#### 首次交付

**R1 · P0 / D2、D4**　下图展示在线加载成功的时序。`subscribe()` 返回句柄只表示注册成功。首次交付时限可配置，登录、连接、分页、监听、读取、重试和快照校验共享预算。远程请求需为允许的快照恢复留出时间。

```mermaid
sequenceDiagram
    actor B as 应用
    participant S as SDK
    participant A as 适配层
    participant N as Nacos
    B->>S: subscribe(selector, callback)
    S-->>B: 返回句柄，已开始计时
    par SDK 主动加载
        S->>N: 按需登录并建立或复用连接
        S->>A: GET /instances，取齐所有分页
        A-->>S: 可读且匹配的成员
        S->>S: 去重并固定首批范围
        loop 每个首批成员
            S->>N: 先注册监听，再读取当前值
            N-->>S: 正文与摘要或确认已删除
        end
    and 应用等待首批结果
        B->>S: 通过句柄等待，仅使用剩余时间
    end
    Note over S: 暂记加载期间的变化，不提前回调
    S-->>B: 一次返回完整集合，允许为空
    S->>N: 重新读取暂记的变化
    S-->>B: 只交付与首批不同的状态
```

首轮完整分页后新增的成员不延长本次等待。交付前已确认删除的成员从首批移除。只读到 14/15 条时不能报成功，也不能用旧快照拼第 15 条。临时故障按[数据源选择规则](#启动时选择数据源)处理。

| 交付形式 | 内容 | 约定 |
|---|---|---|
| 首批结果 | `configs`、`source`、`lastFullSyncTime`、`state` | `configs` 各项含 `category,configId,content,digest`；来源为 `SERVER` 或 `CACHE` |
| `UPSERT` | `kind,category,configId,content,digest` | 新增或更新；不逐条重发首批相同值 |
| `DELETE` | `kind,category,configId` | 仅确认删除后发出，不带正文；由应用决定如何释放资源 |

应用自行选择等待哪些订阅。虚拟机分类合法为空时正常启动并继续发现。若所等订阅明确被拒绝或到期仍无完整结果，SDK 报错，应用处理启动失败。等待超时不等于退订，关闭句柄会结束等待并返回可识别的关闭错误。

> **交付边界**　15 条配置全部取得，即使 `vm003` 离线也算首次交付成功。SDK 不等待业务连接，不决定应用何时对外服务。

#### 增量通知与退订

假设每次操作都在应用收到上一次变化后进行，应用无须重新订阅：

| 管理方操作 | 订阅应用收到的事件 |
|---|---|
| [新增 `vm003`](#新增配置)，端口为 `443` | SDK 发现新成员后发出 `UPSERT`，携带 `vm003` 的完整配置。 |
| [查询 `vm003`](#查询配置) | 查询不改变配置，不触发通知。 |
| [把端口改为 `8443`](#修改配置) | `UPSERT`，携带更新后的完整配置。 |
| [删除 `vm003`](#删除配置) | 确认删除后发出 `DELETE`，只带实例标识。 |

```mermaid
sequenceDiagram
    actor B as 业务应用
    participant S as 应用 SDK
    participant A as 适配层
    participant N as Nacos
    S->>A: 定期刷新分类成员
    A-->>S: 发现新增的 vm003
    S->>N: 注册 vm003 监听，再读取当前值
    N-->>S: 返回端口为 443 的配置及摘要
    S-->>B: UPSERT，交付 vm003
    loop 收到已监听实例的变化通知
        N-->>S: vm003 发生变化
        S->>N: 读回当前状态
        alt 摘要发生变化
            S-->>B: UPSERT，交付端口为 8443 的完整配置
        else 确认已删除
            S-->>B: DELETE，仅交付实例标识
        else 读取超时
            S->>S: 保留已知状态，重试读取，不发 DELETE
        end
    end
    B->>S: 取消订阅或关闭句柄
    S->>S: 停止该订阅的刷新、重试和新回调
    opt 仍有监听且没有其他订阅引用
        S->>N: 注销不再需要的监听
    end
```

应用取消订阅后，SDK 停止为该订阅启动新回调。其他订阅仍可继续接收同一实例的变化。回调失败、断线和恢复的处理见[第 06 章](#06-sdk-运行与故障恢复)。

### 配置增删改查

管理方可通过适配层 HTTP 或管理档 SDK 操作 `vm003`。两者分别调用 Nacos 原生接口，开发档 SDK 只能查询和订阅。下图中的“适配层或管理 SDK”表示二选一。SDK 调用按首版目标接口示意，当前实现差异见[交付边界](#交付边界)。

#### 适配层配置接口

例：`/instance?tenant=demo&category=machine.virtual&configId=vm003`。四种操作都使用这三个查询参数和 `Authorization: Bearer <accessToken>`。适配层检查账号启用状态和受管租户，将完整分类的第一段映射为组，以调用者身份访问 Nacos，无须 `ROLE_ADMIN`。分页列举仍用 `GET /instances`。

| 方法 | 调用方提交 | 成功结果 |
|---|---|---|
| `POST /instance` 新增 | 完整 JSON 正文；适配层设置 `casMd5: NOT_EXISTS` | 201，`data: true` |
| `GET /instance` 查询 | 仅查询参数 | 200，`data` 含原始正文字符串 `content` 和摘要 `digest` |
| `PUT /instance` 修改 | 完整 JSON 正文，请求头 `casMd5` 为查询得到的旧摘要 | 200，`data: true` |
| `DELETE /instance` 删除 | 仅查询参数；适配层先读回核对分类和 ID | 200，`data: true`，包括确认已不存在 |

新增、修改使用 `Content-Type: application/json`，正文中的 `category`、`configId` 必须与查询参数一致。适配层不复制模型规则。Nacos 明确返回 `data:false` 时报告 `REJECTED`，不能猜测是模型拒绝还是并发冲突。写请求结果不明时按原 ID 查询核对，不自动重发。

```mermaid
flowchart TD
    C[管理方] --> A[适配层 HTTP]
    C --> S[管理 SDK]
    A -->|检查账号和受管租户| Op{操作}
    S --> Op
    Op -->|新增或修改| W[Nacos 检查写权限]
    W -->|允许| V{插件按完整分类校验模型、字段类型和取值约束}
    V -->|通过| CAS[按新增标记或旧摘要执行条件发布]
    V -->|不通过或无规则| Fail[拒绝操作，不写入也不通知]
    W -->|拒绝| Fail
    Op -->|查询或删除| R[Nacos 检查读权限并返回当前配置]
    R -->|读到配置| ID{完整分类和 ID 一致？}
    ID -->|否| Fail
    ID -->|是，查询| Return[返回正文与摘要]
    ID -->|是，删除| D[Nacos 检查写权限后删除，不校验业务字段]
    R -->|无权限或读取失败| Fail
    R -->|确认不存在| Absent[查询返回未找到，删除视为完成]
    CAS -->|成功| Done[Nacos 保存变更并通知监听方]
    D -->|成功| Done
    CAS -->|拒绝| Fail
    D -->|拒绝| Fail
```

#### 新增配置

给第三台虚拟机分配 `configId=vm003`，按 `machine.virtual` 模型填入全部字段。管理 SDK 调用 `publish`，传入分类、ID、业务字段和新增标记 `NOT_EXISTS`。SDK 组装的完整配置如下：

```json
{
  "category": "machine.virtual",
  "configId": "vm003",
  "machineId": {"type": "string", "value": "vm003"},
  "machineIp": {"type": "ipv4", "value": "192.0.2.13"},
  "machinePort": {"type": "port", "value": "443"}
}
```

通过适配层新增时，将上面的 JSON 作为 `POST /instance` 的请求体。适配层向 Nacos 提交 `namespaceId=demo`、`groupName=machine`、`dataId=vm003`，以 `content` 传完整 JSON，请求头带 `casMd5: NOT_EXISTS`。这是项目暂用约定。同租户同组已有该 ID 时不得覆盖。

```mermaid
sequenceDiagram
    actor M as 管理方
    participant S as 适配层或管理 SDK
    participant N as Nacos
    participant P as 服务端模型插件
    M->>S: POST /instance 或 publish 新增 vm003
    S->>S: 核对分类、实例标识和完整正文
    S->>N: POST /v3/admin/cs/config，casMd5=NOT_EXISTS
    N->>P: 写权限通过，按 machine.virtual 校验新配置
    P->>P: 核对模型字段、类型和取值约束，如 port 匹配 443
    P-->>N: 通过才执行条件新增，否则拒绝
    alt 保存成功
        N-->>S: data 为 true
        S-->>M: 新增成功
        Note over S,N: 订阅方通过下一轮成员发现找到 vm003
    else 已存在或校验未通过
        N-->>S: 拒绝写入，原配置不变
        S-->>M: 报告失败，不改用覆盖写
    end
```

#### 查询配置

| 要查什么 | SDK 调用 | 返回结果 |
|---|---|---|
| `vm003` 的具体配置 | `get("machine.virtual", "vm003")` | 远程读取完整正文和摘要 `digest`，本例端口为 `"443"`。修改时保留这次读到的摘要。 |
| 当前租户有哪些虚拟机 | `list("machine.virtual", 1, 50)` | 返回第一页可读成员的分类、组和 ID，不含正文。`hasMore` 为真时继续翻页。 |

按 ID 查询时，适配层和 SDK 还要核对正文中的完整分类和 ID。实例不存在或分类不匹配时返回 `NOT_FOUND`；权限不足或请求超时单独报错。

```mermaid
sequenceDiagram
    actor B as 调用方
    participant S as 应用 SDK
    participant A as 适配层
    participant N as Nacos
    alt 通过适配层按 ID 查询
        B->>A: GET /instance（租户、分类、ID）
        A->>N: 以调用者身份读取当前实例
        N-->>A: 返回实例详情或读取错误
        A-->>B: 核对分类和 ID 后返回正文与摘要，或报告错误
    else SDK 按 ID 查询配置正文
        B->>S: get(machine.virtual, vm003)
        S->>N: GET /v3/admin/cs/config
        N-->>S: 返回实例详情或读取错误
        alt 读取成功且分类匹配
            S-->>B: 返回完整正文和摘要
        else 实例不存在或分类不匹配
            S-->>B: NOT_FOUND
        else 拒绝访问或超时
            S-->>B: 返回对应错误，不读本地快照
        end
    else 按分类列举成员
        B->>S: list(machine.virtual, 1, 50)
        S->>A: GET /instances（租户、分类、页码、页大小）
        A->>N: 按调用者权限查询候选配置
        N-->>A: 返回可读配置
        A-->>S: 按完整分类过滤后返回当前页
        S-->>B: 返回成员标识和分页信息，不含正文
    end
```

#### 修改配置

把 `vm003` 的端口从 `"443"` 改为 `"8443"`：

1. 用 `get` 读取当前配置和摘要。
2. 只改 `machinePort.value`，保留 `machineId`、`machineIp` 和所有字段的类型。
3. 调用 `publish("machine.virtual", "vm003", fields, digest)`，提交**全部业务字段**和第一步的旧摘要。适配层使用 `PUT /instance`，把请求头 `casMd5` 设为旧摘要。

成功后再查，端口应为 `"8443"`，其他字段不变。若发布被拒绝，不改用覆盖写。确认有其他人抢先修改时，先重读最新内容，再决定是否继续修改。

```mermaid
sequenceDiagram
    actor M as 管理方
    participant S as 适配层或管理 SDK
    participant N as Nacos
    participant P as 服务端模型插件
    M->>S: GET /instance 或 get 读取 vm003
    S->>N: 远程读取 vm003
    N-->>S: 当前正文和 MD5
    S-->>M: 端口为 443 的完整配置及摘要
    M->>M: 只把端口改为 8443
    M->>S: PUT /instance 或 publish（完整配置、旧摘要）
    alt 未提供旧摘要
        S-->>M: 拒绝修改，不发送发布请求
    else 已提供旧摘要
        S->>N: POST /v3/admin/cs/config，casMd5 为旧摘要
        N->>P: 写权限通过，校验修改后的完整配置
        P->>P: 核对分类不变、模型字段和约束，8443 合法，70000 非法
        P-->>N: 通过才比较旧摘要并写入，否则拒绝
        alt 保存成功
            N-->>S: data 为 true
            S-->>M: 修改成功
        else 服务端拒绝
            N-->>S: 返回拒绝结果
            S-->>M: 报告失败，保留已知原因
        end
    end
```

#### 删除配置

调用适配层 `DELETE /instance` 或管理 SDK `remove("machine.virtual", "vm003")`。先读回核对完整分类和 ID，匹配后再请求 Nacos 删除。确认实例已不存在视为完成；分类或 ID 不符、无权限或读取失败时不发起删除。**删除不重新校验业务字段**，避免旧配置因不符合当前模型而无法清理。

删除成功后，再查询 `vm003` 返回 `NOT_FOUND`。已订阅该实例的应用在确认删除后收到 `DELETE`。其他虚拟机配置和 `machine.virtual` 模型保留。先查后删的并发限制见[删除并发风险](#删除并发风险)。

```mermaid
sequenceDiagram
    actor M as 管理方
    participant S as 适配层或管理 SDK
    participant N as Nacos
    M->>S: DELETE /instance 或 remove 删除 vm003
    S->>N: GET /v3/admin/cs/config，按调用者读权限查询
    N-->>S: 返回当前配置或读取结果
    S->>S: 核对完整分类和 ID，不校验字段取值
    alt 确认实例已不存在
        S-->>M: 删除目标已达成
    else 分类或 ID 不符、无权限或读取失败
        S-->>M: 报告错误，不发送删除请求
    else 分类和 ID 均匹配
        S->>N: DELETE /v3/admin/cs/config
        N->>N: 检查删除权限并执行删除
        N-->>S: 返回删除结果
        S-->>M: 返回成功或错误
        Note over S,N: 订阅方确认实例已删除后才交付 DELETE
    end
```

### 配置发布与并发控制

#### 发布校验

**普通新增与修改共用一套规则（D6）。** 即使只修改端口，也要提交完整实例。调用方可以在生成配置时显式填入默认值。SDK 和插件不自动补字段，只有模型升级时的批量更新程序会为已有配置补上新增字段。

| 检查项 | 接受条件 | 拒绝示例 |
|---|---|---|
| 实例身份 | `configId` 与 `dataId` 一致，根分类与组一致；已有实例不换分类 | 在 `machine` 组写入其他根分类 |
| 字段集合 | 与完整分类对应的模型一致，不多不少 | 即使有默认值也不能省略 `machinePort` |
| 类型与值 | `type` 与模型一致，`value` 为字符串且满足完整匹配 | 伪造 `string` 类型、数字 `443`、`null` 或端口 `"70000"` |
| 空字符串 | `""` 是否合法由该字段的约束决定 | 上例的 `port` 不接受空串 |
| 单实例大小 | 以 Nacos 服务端实际限制为准，SDK 和插件不另设上限 | 超限拒绝，不截断，不凭通用拒绝推断超限 |

```mermaid
sequenceDiagram
    actor C as 适配层、管理 SDK 或原生 HTTP 调用方
    participant N as Nacos
    participant P as Before 插件
    participant D as 规则库
    C->>N: 发布完整正文及写入条件
    N->>N: 检查租户和组写权限
    alt 没有权限
        N-->>C: 拒绝写入
    else 有权限
        N->>P: 发布前校验
        P->>D: 读取模型和字段约束
        D-->>P: 规则或读取错误
        P-->>N: 返回校验结果
        alt 规则不可用或校验失败
            N-->>C: 拒绝，不写入、不通知
        else 校验通过
            N->>N: 执行条件写入
            N-->>C: 返回业务结果，仅保存成功才触发通知
        end
    end
```

所有节点均须启用插件。规则库不可读时拒绝发布，不把基础设施错误报成字段错误。HTTP 和 RPC 写入都需要验证拦截结果，批量导入和灰度发布在验证前不开放。

#### 原生 HTTP 与 SDK 对照

使用[适配层配置接口](#适配层配置接口)时由适配层转发，管理 SDK 也可直接访问 Nacos。下表前四行是 Nacos 原生路径，相对于默认上下文 `/nacos`，使用调用者自己的凭据。前三行都传 `namespaceId,groupName,dataId`。最后一行为适配层接口。直接调用原生删除时，调用方须自行读回核对目标。

| 操作 | 方法与路径 | 参数与结果 |
|---|---|---|
| 新增或修改 | `POST /v3/admin/cs/config` | 完整 `content`，条件发布使用请求头 `casMd5`；检查 HTTP 和业务结果 |
| 读单实例 | `GET /v3/admin/cs/config` | 返回 `content,md5`，区分未找到与拒绝访问 |
| 删除 | `DELETE /v3/admin/cs/config` | 删除指定实例，检查原生返回结果 |
| 按组列举 | `GET /v3/admin/cs/config/list` | `namespaceId,groupName,dataId,pageNo,pageSize`，返回候选实例 |
| 按分类列举 | `GET /instances` | `tenant,selector`，可选 `page,pageSize`；返回可读成员，不返回正文 |

| SDK 方法 | 档位 | 调用约定 |
|---|---|---|
| `get(category, configId)` | 两档 | 始终远程读，返回 `{content,digest}`。不存在或实际分类不匹配报 `NOT_FOUND`，无权限单独报错。 |
| `list(selector, page, pageSize)` | 两档 | 复用适配层发现接口，分页参数可省略。 |
| `publish(category, configId, fields, expectedDigest)` | 管理 | `fields` 为全部业务字段，SDK 组装 `category,configId`。新增与修改表达不同的写入意图。 |
| `remove(category, configId)` | 管理 | 先读回核对分类；不符时拒绝删除。已不存在视为完成，读取失败或无权限不能当作不存在。 |

#### 并发写入

**D3 · 同一实例允许多个写入方。** 适配层和管理 SDK 通过同一个 Nacos 原生 HTTP 发布接口表达两种意图。条件写失败绝不改成无条件覆盖。

| 写入意图 | 发送条件 | 调用方处理 |
|---|---|---|
| 新增 `vm003` | 暂用 `casMd5=NOT_EXISTS`，已有实例不得覆盖 | 这是项目约定，不是 Nacos 官方协议；升级时必须回归。 |
| 修改 `vm003` | 先 `get`，将所读旧正文的 MD5 作为 `expectedDigest`；缺少摘要拒绝修改 | 确认冲突后，重读最新内容、在新内容上重算修改，不能只换摘要再提交旧正文。 |

| 结果 | 判定 | 下一步 |
|---|---|---|
| `SUCCESS` | HTTP 与业务响应均成功且发布结果为 `data:true` | 只说明服务端已保存 |
| `REJECTED` | 明确拒绝，包括只收到 `data:false` | 保留可用错误信息，不猜是校验失败还是摘要冲突 |
| `CONFLICT` | 有充分信息确认版本冲突 | 由调用方决定是否重读重算 |
| `UNKNOWN` | 例如保存后响应丢失 | 用原 ID 读回核对目标内容，不换 ID、不盲目重发 |

下面假设 `vm003` 在两次提交期间一直存在，两个管理方分别基于同一份旧配置修改不同字段。

```mermaid
sequenceDiagram
    participant A as 管理方甲
    participant N as Nacos
    participant B as 管理方乙
    A->>N: 读取 vm003
    N-->>A: 当前正文，摘要 D1
    B->>N: 读取 vm003
    N-->>B: 同一正文，摘要 D1
    A->>N: 带 D1 发布新端口
    N-->>A: 保存成功，正文摘要变为 D2
    B->>N: 带 D1 发布新 IP
    N-->>B: 拒绝，D1 已不匹配
    Note over B,N: 仅收到 data 为 false 时，乙不能据此断定冲突原因
    B->>N: 重新读取 vm003
    N-->>B: 含新端口的正文，摘要 D2
    opt 乙决定继续修改
        B->>B: 保留甲的新端口，仅修改 IP
        B->>N: 带 D2 发布重新计算的完整正文
        N-->>B: 返回本次条件写入结果
    end
```

#### 删除并发风险

| 顺序 | 风险 | 证据 |
|---|---|---|
| A 读 `vm003` → B 删除并确认不存在 → A 带旧摘要修改 | `insertOrUpdateCas` 在记录不存在时走新增分支，可能重新创建实例 | 已复现 |
| A 核对分类 → B 删除后复用同一 ID → A 执行原生删除 | 原生删除不比较摘要，可能误删新实例 | 待验证 |

SDK 或前置插件的检查与实际写入不在同一事务。数据源插件生成插入 SQL 时拿不到旧摘要。双插件传递写入意图依赖 Nacos 内部请求上下文和 Mapper 加载顺序，尚未验证。首版暂不承诺上述操作的严格隔离。

### 历史与回滚

**R5 / R6 · P0**　模型 `version` 表示规则版本，实例历史版本标识某次发布，正文 `digest` 用于内容比较和条件写入。三者不能互换。

1. 按调用方权限查询指定租户、组和实例的 Nacos 历史，展示目标版本与当前内容的差异。
2. 按**当前模型**检查历史内容。若历史版本缺少当前必需字段，拒绝直接回滚，先转换再校验。
3. 以**当前正文摘要**为条件重新发布，成功后读回并验证订阅通知。冲突按[并发写入](#并发写入)处理。
4. 适配层先在 PostgreSQL [csc_rollback_audit](./adapter/history.sql) 记录操作者、时间、目标实例、来源版本和 `UNKNOWN`，完成后更新结果。审计不存令牌或配置正文。操作中断时按原 ID 读回核对。

以下接口均使用 Bearer 令牌，带查询参数 `tenant=demo&category=machine.virtual&configId=vm003`。版本选择使用 `historyId` 字符串，不能用 MD5 替代。同一正文可能有多条历史记录，Nacos 3.3.1 更新时记录的是更新前的正文。

| 目的 | 适配层接口 | 输入和结果 |
|---|---|---|
| 列表 | `GET /instance/history` | `page` 默认 1，`pageSize` 默认 20、上限 100。返回 `items`、页码、页大小和 `hasMore`。按原生分页再过滤完整分类，空页也要看 `hasMore`。 |
| 详情 | `GET /instance/history` | 加 `historyId`，返回版本标识、摘要、修改时间、操作者、操作类型和原始正文。 |
| 比对 | `GET /instance/diff` | 加 `historyId`，返回 `currentDigest`、`targetDigest` 和从当前到目标的文本差异 `diff`。 |
| 回滚 | `POST /instance/rollback` | 加 `historyId`，请求头 `casMd5` 传比对所得 `currentDigest`，请求体为空。按当前模型重新发布并核对读回，成功返回 `{content,digest}`。 |

适配层复用 Nacos `/v3/admin/cs/history/list` 和 `/v3/admin/cs/history`，按调用者权限取得历史并核对资源归属。历史列表不提供可靠的摘要，需查版本详情。回滚需要读写权限，仅允许回滚至新增或修改版本。当前实例不存在时拒绝回滚，先查后写的并发边界仍见 [D3](#删除并发风险)。

```mermaid
sequenceDiagram
    actor M as 管理方
    participant N as Nacos
    participant P as 模型校验插件
    participant S as 订阅应用 SDK
    M->>N: 按租户、组和 ID 查询历史及当前配置
    N-->>M: 返回有权查看的历史内容、当前正文和当前摘要
    M->>M: 对比差异，选择要恢复的版本
    M->>N: 携带当前摘要重新发布目标内容
    N->>P: 按当前模型校验
    P-->>N: 返回校验结果
    alt 历史内容不符合当前模型
        N-->>M: 拒绝回滚，保留现值
    else 校验通过
        N->>N: 使用当前摘要执行条件写入
        alt 保存成功且内容变化
            N-->>M: 发布成功
            N-->>S: 通知实例变化
            S->>N: 读回最新配置
            N-->>S: 返回恢复后的正文和摘要
            M->>N: 读回并核对回滚结果
            N-->>M: 返回当前正文和摘要
        else 条件写入被拒绝
            N-->>M: 返回失败，不强制覆盖
        end
    end
    M->>M: 记录操作人、时间、实例、来源版本和结果
```

## 06 SDK 运行与故障恢复

### 缓存与快照设计

**R2 · P0 / D1**　运行中断网，SDK 保留内存中的配置；断网期间应用重启，内存已经丢失，SDK 才需要从磁盘恢复订阅。Nacos 始终是配置的唯一权威源。

| 数据来源 | 保存什么 | 什么时候用 |
|---|---|---|
| Nacos 服务端 | 当前已发布的配置实例 | 在线首次加载、变更读回、重连对账及单实例 `get()` |
| SDK 内存缓存 | 当前订阅的成员、最近读到的正文和摘要、每个实例最后成功交付的摘要 | 运行中判断变化、合并通知和重试回调；进程退出后丢失 |
| SDK 本地快照 | 已提交的订阅清单及其引用的配置正文 | 跨进程恢复首批配置；只有服务暂时不可用且允许离线启动时才读取 |

例如，应用已取得 15 台虚拟机的配置。断网后，应用可以继续使用这 15 份配置，SDK 不会用磁盘上的旧值覆盖内存。若此时重启应用，SDK 仍先尝试联网，遇到临时故障后才检查快照。

缓存只服务于订阅。`get()` 始终远程读取。SDK 不监听手工编辑的快照，不支持离线发布、删除或恢复后向 Nacos 回写。

#### 启动时选择数据源

[SDK 启动流程图](#sdk-启动流程)展示了判断顺序。在线加载、重试和快照校验共用从 `subscribe()` 起算的时限，默认 10 秒。缓存启动不表示已在线认证。

| 首次加载的结果 | SDK 行为 |
|---|---|
| 在线取得完整集合 | 返回 `SERVER`，更新内存和启用的快照。确认的空集合也要提交空清单，不复用旧成员。权限过滤后的空列表不等于明确拒绝。 |
| 登录、建连、发现或读取时暂时不可达或超时 | 允许离线且快照有效时，立即整份返回 `CACHE`、`DEGRADED` 和原 `lastFullSyncTime`，后台重连。 |
| 临时故障且没有可用快照 | 在剩余预算内重试远程加载，到期报超时。次数和间隔由 SDK 管理。 |
| 明确登录失败、拒绝访问或撤权 | 立即报错，不回退。已知删除或撤权的数据不能从旧清单恢复。 |
| 身份不符、内容非法、调用取消 | 报告相应错误，不按临时断网处理。 |

#### 本地快照

Java、Python 和 Starter 使用相同的配置语义。文件缓存开关只控制磁盘读写，不影响运行中的内存缓存。

| 配置项 | 默认值 | 作用 |
|---|---|---|
| `csc.cache.enabled` | `true` | 关闭时不读写磁盘快照，只使用在线数据和内存 |
| `csc.cache.directory` | 应用独立目录 | 需要跨容器重建恢复时持久化此目录 |
| `csc.cache.allow-offline-startup` | `true` | 关闭时即使有快照也要求在线取齐首批 |
| `csc.cache.max-age` | 不限 | 可设正时长，如 `24h`，仅限制离线启动资格 |

**年龄 = 当前时间 − `lastFullSyncTime`。** 只有全部分页和实例对账成功才更新时间，即使内容没变也更新。单实例变更、读文件、重启和离线恢复都不刷新它，文件修改时间不参与判断。设置 `24h` 时正好 24 小时可用，超过才拒绝离线启动。超龄不删文件、不清空内存、不发 `DELETE`。

完全离线时无法感知远端之后发生的删除或撤权。必须在线确认的应用应关闭离线启动。

#### 文件组织与提交顺序

SDK 按环境、集群、应用、调用身份和 `tenant` 隔离快照。同一范围内，**每个实例保存一份逻辑正文，每个订阅范围保存一份清单**。以下是租户 `demo` 下两个订阅恰好匹配相同三台虚拟机时的逻辑关系，名称仅作示意：

```text
应用快照目录 / 环境 / 集群 / 应用 / 身份 / demo
├── 实例正文（group/configId）
│   ├── machine/vm001
│   ├── machine/vm002
│   └── machine/vm003
└── 订阅清单（selector）
    ├── machine.virtual → vm001、vm002、vm003
    └── machine*        → vm001、vm002、vm003
```

两个订阅可以共用 `vm003` 同一版本的 Nacos 原始正文。每份清单记录格式版本、所属范围、`lastFullSyncTime` 和每个成员的 `group`、`category`、`configId`、正文摘要及文件引用。快照不保存 SDK 登录口令或令牌；业务敏感字段的处理见[暂缓事项](#暂缓事项)。

首次完整同步后才提交清单。更新时先保存变更正文，再逐份原子替换相关清单，最后清理不再被任何清单引用的旧版本。磁盘仅保留恢复所需的版本，不保存无限历史。

| 情况 | 处理方式 |
|---|---|
| 新正文写完，替换清单前进程退出 | 旧清单仍指向旧正文。重启只加载已提交清单引用的版本，不扫描目录拼装集合。 |
| 两个清单先后更新 | 一个清单指向新版、另一个仍指向旧版时，两个版本都保留。 |
| 确认删除 `vm003` | 先移除相关清单中的引用，再回收无人引用的正文。最后一个成员被删除时提交空清单。 |
| 一轮加载只读到 14/15 条 | 部分结果不能替换完整清单，也不能从旧快照补第 15 条。 |
| 磁盘写入失败 | 继续交付在线结果并报告持久化失败，不能把本次同步时间写到旧快照上。 |

**持久化失败的边界**　例如，SDK 已确认删除 `vm003`，但磁盘故障导致旧清单无法更新或作废。当前进程仍按已删除处理。若此时应用重启且服务端不可达，新进程仅凭旧文件无法得知这次删除。撤权也有同样的限制。需要每次启动都确认最新权限和成员的应用，应关闭离线启动。

#### 在线更新与快照写入

以 `vm003` 的端口从 `443` 改为 `8443` 为例。SDK 收到通知后，先向 Nacos 读回实际配置。保存快照与业务回调分别记录结果，二者互不作为成功条件。

```mermaid
sequenceDiagram
    participant N as Nacos
    participant S as 应用 SDK
    participant F as 本地快照目录
    actor B as 业务应用
    N-->>S: 通知 vm003 发生变化
    S->>N: 读取当前正文和摘要
    N-->>S: 端口为 8443 的配置及新摘要
    S->>S: 更新内存中的正文和 latestDigest
    par 已启用文件缓存
        S->>F: 保存 vm003 新版本正文
        F-->>S: 正文保存成功
        S->>F: 逐份原子替换相关清单
        S->>F: 清理无人引用的旧版本
    and 向应用交付
        S->>B: UPSERT，交付完整配置
        alt 回调成功
            B-->>S: 正常返回
            S->>S: 更新 deliveredDigest
        else 回调失败
            B-->>S: 抛出异常
            S->>S: 保留上次成功交付的摘要，安排重试
        end
    end
```

**快照记录 SDK 已同步的配置，不代表业务已经生效。** 即使端口 `8443` 已写入快照，应用仍可能在使用旧连接。回调失败按[回调与业务生效](#回调与业务生效)重试，不回退已同步的配置。

#### 离线启动与恢复对账

SDK 先核对清单格式、身份、租户、订阅范围和快照年龄，再逐项校验成员标识与正文摘要。**空清单代表已同步的空集合，缺失清单代表没有快照。** 任一引用缺失、正文损坏或摘要不符，该订阅整份快照不可用。

假设应用重启时 Nacos 暂时不可达，磁盘快照中 `vm003` 的端口还是 `443`。应用离线期间，管理方把服务端配置改成了 `8443`。

```mermaid
sequenceDiagram
    actor B as 业务应用
    participant S as 应用 SDK
    participant F as 本地快照目录
    participant A as 适配层
    participant N as Nacos
    B->>S: 订阅 machine.virtual 并等待首批配置
    S->>N: 尝试登录和建连
    N-->>S: 暂时不可达
    S->>F: 允许离线启动，读取清单及引用的正文
    F-->>S: 返回上次提交的完整快照
    S->>S: 在剩余时限内校验通过，恢复内存集合
    S-->>B: 整份交付 CACHE，状态 DEGRADED，保留原同步时间
    Note over S,N: SDK 在后台持续重连
    S->>N: 服务恢复后重新认证
    S->>A: 重新发现全部可读成员
    A-->>S: 返回完整分页结果
    S->>N: 恢复监听并读回当前配置
    N-->>S: vm003 端口已变为 8443，其他实例未变
    S->>S: 按实例和摘要对账，刷新完整同步时间
    S->>F: 提交更新后的正文与清单
    S-->>B: 仅对 vm003 发 UPSERT
    S-->>B: 恢复正常后通知一次 READY
```

### 断线与权限变化

| 事件 | 当前处理 | 恢复条件 |
|---|---|---|
| Nacos 断线 | 保留内存，进入 `DEGRADED` 时通知一次，持续重试不重复通知 | 原地址重连、重新认证，恢复发现和监听并完成对账 |
| 仅适配层不可用 | 发现降级，原生监听仍可交付已知实例的变化 | 重新取齐分页，补齐新增成员 |
| 令牌到期 | SDK 刷新令牌，失败时报告原因，不匿名访问 | 认证恢复后继续同步 |
| 明确撤权 | 停止相关读取和监听，报告权限错误，不发伪删除，不回退缓存 | 权限恢复后重新同步 |
| 已确认删除 | 移除相关引用和不再使用的监听，通知 `DELETE` | 应用自行处理业务资源 |

运行中断线后也按[恢复对账流程](#离线启动与恢复对账)处理。仅通知新增、变化和确认删除，未变的实例不重复交付，也不再返回第二份首批结果。

**R8 · P1 / D4、D5**　单分类十几台虚拟机时，从 Nacos 和适配层均可用起，目标 **30 秒内**恢复监听并完成 SDK 对账，不含业务处理时间。超时仍保留配置、继续重连。三节点均为 `UP` 和跨节点读回成功不能替代 Service 故障恢复测试。

当前适配层每页重新扫描候选组并读取详情。若同组有 1000 个匹配实例、每页 100 个，单轮发现可能产生约 10000 次详情查询。这是估算。应实测加载耗时、通知延迟、上游请求量和资源占用，不套用典型规模的 30 秒目标。减少重复扫描和监听注册时仍须保持权限隔离、分类匹配与断线补偿。

### 回调与业务生效

**R3 · P0 / R7 · P1**　服务端保存是**已发布**；应用取得首批集合或增量回调正常返回是**已交付**；新配置能否使用由应用判断。例如 `vm003` 更换 IP 后，应用可先建立新连接，成功再切换，失败保留旧连接。回调返回不能证明后续异步任务已成功。

SDK 为每个订阅的每个实例分别记录 `latestDigest`（最新读到）和 `deliveredDigest`（最近交付成功）。回调抛错时报告失败，不推进交付摘要，不重新发布到服务端。业务回调应能处理重复交付。

| 情形 | 调度规则 |
|---|---|
| 回调连续失败 | 依次等待 `1 → 2 → 4 → 8 → 16 → 32 → 60` 秒，此后每 60 秒重试，不限次数。每次先读回最新状态，只交付仍需同步的差异。成功后重置。 |
| 退避时又收到相同摘要 | 保持监听和定期对账，不打断退避。 |
| V2 失败后读到 V3 | 取消 V2 的待重试任务；若仍有差异，尽快调度 V3。 |
| V2 回调中又出现 V3、V4 | 同一订阅的同一实例串行执行，只保留最新状态。V2 结束后再判断是否交付 V4，其他实例独立处理。 |
| 单次回调超过 60 秒 | 只告警一次，不强制中断、不并发重试。一直不返回时该实例继续等待。首版不增加阈值和退避参数。 |
| 退订或关闭 | 停止重试和新回调，已开始的回调允许结束。同一句柄可重复取消；最后一个引用退出后释放底层监听。关闭客户端释放连接、线程和任务。 |

### 订阅状态与错误通知

**R4 · P0**　句柄提供 `status()`、`onError` 或语言等价接口。记录订阅范围、首批是否完成、成员数、最近完整同步时间、最近错误类型与失败阶段。状态和日志不含密码、令牌或配置正文。

| 状态 | 含义 |
|---|---|
| `INITIALIZING` | 正在首次加载 |
| `READY` | 已完成同步，当前没有已知异常 |
| `DEGRADED` | 使用离线快照，或发现、监听、读取、交付异常，正在恢复 |
| `FAILED` | 例如明确撤权，需要调用方处理 |
| `CLOSED` | 已退订或关闭，不再启动新回调 |

首批交付与当前健康状态分别记录。离线启动可以同时满足“首批已完成”和“当前降级”。单实例读取成功不能把仍然失败的分类发现标为已恢复。

## 07 验收与限制

### 设计决策

| 编号 | 结论 | 状态 |
|---|---|---|
| D1 | [服务端优先](#启动时选择数据源)。默认启用快照并允许离线启动，快照年龄默认不限。 | 已确认 |
| D2 | [订阅独立交付](#首次交付)。空集合有效，应用决定等待哪些订阅、如何使用配置。 | 已确认 |
| D3 | [允许多方写入](#并发写入)。新增暂用 `NOT_EXISTS`，修改必须带旧摘要。删除并发与 ID 复用暂缓。 | 部分确认 |
| D4 | [首批默认限时 10 秒](#首次交付)；[失败重试](#回调与业务生效)间隔最长 60 秒，单次回调超过 60 秒告警；典型规模恢复目标 30 秒。 | 已确认 |
| D5 | [单一 Service 地址](#部署与一致性)。SDK 通过原地址重连，Kubernetes 选择后端节点。 | 已确认 |
| D6 | [普通发布](#发布校验)必须完整；迁移时允许新旧结构共存；大小沿用服务端限制。业务敏感字段暂缓。 | 部分确认 |

### 适配层错误码

错误体包含 `code`、`message`，可定位字段时附 `field`。下表只适用于适配层，Nacos 原生发布结果按[并发写入](#并发写入)判定。

| HTTP | 错误码示例 | 调用方动作 |
|---|---|---|
| 400 | `INVALID_ARGUMENT`、`INVALID_VALUE` | 修正文件、字段或分页参数 |
| 401 / 403 | `UNAUTHENTICATED` / `FORBIDDEN` | 前者重新认证，后者调整授权，避免循环重试 |
| 404 | `NOT_FOUND` | 核对租户、名称及依赖模型 |
| 409 | `REJECTED` | Nacos 明确拒绝实例写入；保留已有配置，不能据此认定为并发冲突 |
| 409 | `ALREADY_EXISTS`、`MODEL_IN_USE`、`MIGRATION_PENDING` | 查询重名对象、先调整子模型或检查在途迁移 |
| 501 | `NOT_SUPPORTED` | 首版不支持，不重试 |
| 503 | `UNAVAILABLE`、`UNKNOWN` | 查询可退避重试；写入结果未知时按原 ID 读回，不盲目重发 |

### 验收索引

以下是核心业务场景。订阅分别覆盖 Java 手动、Spring Boot Starter 和 Python 手动入口；使用真实依赖和隔离环境，证据不记录凭据。

| 场景 | 操作与预期 |
|---|---|
| 配置增删改查 | 分别通过适配层 HTTP 和管理 SDK 新增 `vm003`，在分类列表中找到它；读回端口 `443`，带旧摘要改为 `8443`，确认其他字段不变；用同组错误分类删除应被拒绝，按正确分类删除后再查应为未找到。 |
| 登录和权限 | 过期令牌被拒绝，重新登录后按原权限访问。只读账号不能写入或跨租户读取同名实例。 |
| 约束和模型 | 批次重名或正则非法则整批不写；未知类型、非法默认值和删除子模型仍使用的字段均被拒绝。 |
| 迁移中断 | 重跑只改不合规实例；多个模型中有一个失败时仍不恢复常规写入和删除。 |
| TC-01 初始交付与新增 | 同组父分类 P 和子分类 A、B，精确订阅子分类首批仅有 A、B；后增 C 时收到 `UPSERT`。 |
| TC-02 空分类与前缀 | `machine*` 可先返回空集合，后续只交付本租户有权读取的匹配项。 |
| TC-03 变更和退出 | 修改、删除 A 分别收到 `UPSERT`、`DELETE`；退订或关闭容器后新增 B 不再启动回调。 |
| TC-04 写入拦截 | 适配层 HTTP、原生 HTTP 和 SDK 提交非法新增、将 `443` 改成 `70000` 或伪造类型均被拒绝；不创建非法实例，原配置仍为 `443`，无非法通知。 |
| TC-05 删除后更新模型 | 完成删除 A 后再启动迁移，A 不重建，B 补默认值并通知。此用例不覆盖并发删除。 |

扩展场景对应 [TODO.md 的 32 项联调清单](./TODO.md#补充联调清单)。P0 优先验证启动、正确性和故障可见性，P1 验证隔离、规模和资源回收。

| 需求 | 设计入口 | 验收编号 |
|---|---|---|
| R1 首批交付 | [加载顺序与预算](#首次交付) | IT-01～03、05、27～28 |
| R2 快照与离线恢复 | [数据源选择](#启动时选择数据源)、[快照写入](#在线更新与快照写入)、[恢复对账](#离线启动与恢复对账) | IT-01、04～05、08～09、19～26 |
| R3 交付与生效 | [回调调度](#回调与业务生效) | IT-06、10、29 |
| R4 状态和错误 | [订阅状态](#订阅状态与错误通知) | IT-04～06、08～09 |
| R5 回滚和审计 | [历史与回滚](#历史与回滚) | IT-15 |
| R6 多方写入 | [写入结果](#并发写入)、[删除并发](#删除并发风险) | IT-11～13 |
| R7 回调隔离与释放 | [串行、合并和退订](#回调与业务生效) | IT-07、10、17～18 |
| R8 规模与多节点 | [断线与恢复](#断线与权限变化) | IT-14、16 |
| D6 字段、兼容与大小 | [发布校验](#发布校验)、[迁移窗口](#升级期间的读写边界) | IT-30～32 |

### 交付边界

- **适配层实例接口**：`/instance` 已通过 Nacos 3.3.1、PostgreSQL 16 和模型插件联调。覆盖增删改查、只读账号、非法字段、重复新增、旧摘要拒绝、同组分类不符及重复删除。执行入口为 `integration.model_upgrade`。
- **SDK 实现**：Java、Python 均提供延迟连接、首批集合、持久化快照、状态和错误通知、回调退避及条件写入。Starter 按订阅暴露句柄。实际接入见 [开发说明](./DEVELOPMENT.md#sdk-首次接入)。
- **专项联调**：`integration.model_upgrade` 覆盖历史比对、回滚及 Java 通知、旧模型拒绝、双租户升级中断重跑及字段边界。`integration.p0_it` 验证两端写入结果未知后读回、迁移中途交付 15 条首批及 10 条差异。
- **已有联调**：模型升级、Java SDK、Python SDK 和三节点基础联调已有通过记录。Java 原生发布在插件拒绝时可能仍报告成功，现有 Java / Python 管理 SDK 使用原生 HTTP 检查业务结果。
- **专项实测**：在 Nacos 3.3.1、PostgreSQL 16 和模型插件环境中，两个 Python 客户端用 `NOT_EXISTS` 并发新增同一 ID，20 轮均只有一方成功且读回一致。实例存在时正确摘要可更新，旧摘要被拒绝；删除后带旧摘要修改已复现误重建。
- **验收状态**：专项实测不能代替两端完整验收。执行入口和环境准备见 [DEVELOPMENT.md](./DEVELOPMENT.md)，进度以 [TODO.md](./TODO.md) 为准。

### 暂缓事项

| 编号 | 待决定的问题 | 当前边界 |
|---|---|---|
| D3 | 删除后能否主动复用 ID？如何防止旧修改误重建、旧删除误删？ | 见[并发风险与证据](#删除并发风险)。双插件方案暂缓，IT-13 保持未验收。 |
| D6 | CSC 是否管理业务密码、令牌、私钥？这些字段能否进入快照？ | 统一管理、外部引用或加密方案尚未选定。禁止保存 SDK 登录凭据不等于业务字段已有保护方案。 |

---

[返回阅读导航](#阅读导航) · 原稿对照：[需求与设计方案](./requirements.md) / [功能流程与详细设计](./functional-design.md)
