# CSC 配置中心与应用 SDK：需求与设计方案

本文是首版需求审核稿。CSC 在原版 Nacos 上增加模型校验和分类订阅，让应用一次取得完整配置，之后只处理变化的实例。**已确认指方案已选定，不代表代码已交付。** 实现与联调进度见 [TODO.md](./TODO.md)，接口实现参考[功能流程与详细设计](./functional-design.md)。

## 审核索引

| 决策 | 状态 | 方案与正文 | 重点验收 |
|---|---|---|---|
| D1 本地快照 | 已确认 | [R2](#r2-本地快照与离线恢复p0)：服务端优先，临时故障可用整份快照；默认不限年龄。 | IT-01、19～26 |
| D2 订阅与应用边界 | 已确认 | [R1](#r1-首次加载与启动就绪p0)、[R3](#r3-配置交付和业务生效p0)、[R4](#r4-订阅状态与错误通知p0)：独立订阅，空集合可启动，删除、撤权和失联分别处理。 | IT-01～05、08、09 |
| D3 并发写入 | 部分确认 | [R6](#r6-并发写入与结果不确定p0)：新增暂用 `NOT_EXISTS`，修改必带旧摘要。删除后旧修改可能误重建，处理方案暂缓。 | IT-11～13 |
| D4 时间与重试 | 已确认 | [R1](#r1-首次加载与启动就绪p0)、[R2](#r2-本地快照与离线恢复p0)、[R3](#r3-配置交付和业务生效p0)、[R7](#r7-回调隔离与资源释放p1)：首次交付默认 10 秒，回调退避间隔上限 60 秒，慢回调 60 秒告警，典型规模恢复目标 30 秒。 | IT-05～07、10、27～29 |
| D5 多节点接入 | 已确认 | [R8](#r8-分类发现与多节点可用性p1)：只配置一个 Nacos Kubernetes Service 地址。 | IT-16 |
| D6 字段与兼容性 | 部分确认 | [发布规则](#d6-实例字段升级兼容与大小限制)：发布不补值，迁移时允许新旧结构共存，大小沿用服务端限制。敏感字段暂缓。 | IT-30～32 |

**按功能阅读：** [模型示例](#模型设计) · [数据流图](#数据流图) · [场景视图](#场景视图) · [模型和约束](#功能1模型和约束管理) · [鉴权和登录](#功能2鉴权和登录) · [分类订阅](#功能3-订阅配置功能) · [实例管理](#功能4-配置管理功能) · [历史与回滚](#r5-历史回滚与审计p0) · [暂缓事项](#暂缓事项)

**验收索引：** 上表列出各决策的重点用例。另见 [R8](#r8-分类发现与多节点可用性p1) 规模测试（IT-14）、[R5](#r5-历史回滚与审计p0) 回滚（IT-15）、[R7](#r7-回调隔离与资源释放p1) 退订与资源回收（IT-17、18）。[完整清单](./TODO.md#补充联调清单)按编号列出场景和预期结果。

## 设计原则与职责

Nacos Server 是配置实例的唯一权威源。保持服务端原版部署，优先复用原生能力，SDK 只做薄封装。可在 SDK 内统一处理的策略不增加配置项，可用明确运维约定解决的问题不增加协调机制。

| 组件 | 职责 |
|---|---|
| Nacos 3.3.1 | 账号、租户与组权限、实例存储、历史记录及变更通知。 |
| 模型插件 | 通过 SPI 在受管实例发布前校验实例标识、分类、字段、类型和值。回滚也必须经过当前规则。 |
| 适配层 | 管理全局模型、约束和升级任务，通过 `GET /instances` 按调用者权限和完整分类发现成员。 |
| Java / Python SDK | 封装原生 HTTP 读写和 gRPC 监听，负责成员发现、配置交付、快照及重连补偿。Spring Boot Starter 复用 Java 订阅。 |
| 业务应用 | 决定启动时等待哪些订阅、何时对外服务，以及如何验证、切换和释放业务资源。 |

**一致性边界：** 以单实例为更新单位。服务恢复、权限有效、配置趋于稳定后，SDK 与服务端最终一致。首次集合完整不代表跨实例原子快照；后续可合并中间版本，不承诺逐条重放。

**当前实现与目标的区别：** Java 使用官方客户端底层 RPC，Python 对接官方客户端内部监听接口，升级依赖时须回归授权、重连和关闭。现有客户端初始化时登录、初值逐项回调；下文的延迟连接、首次整批交付、持久化快照和回调退避是目标行为。接口名为示例，P0、P1 表示开发优先级。

## 模型设计

约束定义字段类型及合法取值，模型定义分类、字段和默认值，实例保存具体业务值。模型由 Excel 生成的脚本不在首版范围内。

### 主模型与子模型

主模型 `machine` 的字段以 `type` 引用约束，以 `value` 指定默认值。

```json
{
  "category": "machine",
  "machineId": {"type": "string", "value": "machine001"},
  "machineIp": {"type": "ipv4", "value": "192.0.2.10"},
  "provider": {"type": "string", "value": "provider1"},
  "machinePort": {"type": "port", "value": "443"}
}
```

子模型 `machine.virtual` 选取父模型字段的子集，保留同名字段的类型。父模型新增字段不自动改变子模型。

```json
{
  "category": "machine.virtual",
  "machineId": {"type": "string", "value": "machine001"},
  "machineIp": {"type": "ipv4", "value": "192.0.2.10"},
  "machinePort": {"type": "port", "value": "443"}
}
```

### 约束与实例示例

先导入约束，再上传模型。以下为示例约束，具体允许的值由导入的正则表达式决定。

```json
{
  "port": {
    "pattern": "^(6553[0-5]|655[0-2][0-9]|65[0-4][0-9]{2}|6[0-4][0-9]{3}|[1-5][0-9]{4}|[1-9][0-9]{0,3}|0)$",
    "description": "0 至 65535 的十进制字符串"
  },
  "ipv4": {
    "pattern": "^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])$"
  },
  "string": {"pattern": "^.*$"}
}
```

实例使用 `category` 指定模型，`configId` 标识实例。字段值为字符串，以下是完整的发布正文：

```json
{
  "configId": "provider1-vmachine001",
  "category": "machine.virtual",
  "machineId": {"type": "string", "value": "vmachine001"},
  "machineIp": {"type": "ipv4", "value": "192.0.2.11"},
  "machinePort": {"type": "port", "value": "443"}
}
```

| 模型变化 | 迁移任务对存量实例的处理 |
|---|---|
| 新增 `zone`，默认值为 `east` | 仅补缺失字段，已有值不覆盖。 |
| 删除 `machinePort` | 仅移除该字段及其值，保留实例和其他字段。 |
| 仅修改默认值 | 不改已有实例。以后生成配置时可显式使用新默认值。 |

## 数据流图
配置中心架构与主要数据流如下：
```mermaid
flowchart TB
    subgraph Client["客户端（Java / Python）与管理平台"]
        Admin["运维平台"]
        Manager["管理档 SDK"]
        Reader["开发档 SDK"]
    end

    subgraph Adapter["适配层"]
        Model["模型 / 约束管理 API<br/>校验子集关系与默认值"]
        Discovery["GET /instances<br/>按权限和分类分页发现"]
    end

    subgraph Server["Nacos 3.x 集群（每个节点启用相同插件）"]
        Entry["HTTP / gRPC 入口与鉴权"]
        Before["配置变更 Before 插件<br/>按实例所属模型校验字段、类型和值"]
        Reject["返回校验错误<br/>不落库，不通知"]
        Publish["Nacos 原生配置发布"]
        Listen["Nacos 查询与监听服务"]
    end

    subgraph Storage["PostgreSQL（按职责分表）"]
        Rules[("模型与约束表")]
        Config[("Nacos 配置表")]
    end

    Admin -->|HTTP 管理模型与约束| Model
    Model -->|读写规则| Rules
    Model -->|模型变更后重新发布受影响实例| Entry
    Manager -->|发现成员| Discovery
    Reader -->|发现成员| Discovery
    Discovery -->|以调用者身份查询候选实例| Entry
    Manager -->|发布、查询与监听| Entry
    Reader -->|仅查询与监听| Entry
    Entry -->|新增或更新配置| Before
    Before -->|按分类读取全局模型与约束| Rules
    Before -->|不通过| Reject
    Before -->|通过| Publish
    Publish -->|持久化实例| Config
    Entry -->|查询或监听| Listen
    Publish -->|发布成功后触发变更通知| Listen
    Listen -.->|通知订阅者| Manager
    Listen -.->|通知订阅者| Reader
```

图中重点展示新增、更新与订阅路径。管理档删除实例仍走 Nacos 鉴权和删除流程，不走新增/更新校验。按 `category` 精确或前缀订阅时，封装 SDK 需要发现匹配的实例并维护监听集合，不能仅按共享的 `group` 区分父子分类。

## 场景视图

以下六张时序图描述首版目标行为，不代表所有流程均已通过联调。

### 1. 登录配置中心

```mermaid
sequenceDiagram
    actor U as 运维脚本
    participant A as 适配层
    actor B as 业务应用
    participant S as SDK
    participant N as Nacos
    alt HTTP 登录
        U->>A: POST /v3/auth/login（账号、密码）
        A->>N: POST /nacos/v3/auth/user/login
        N-->>A: 认证结果
        A-->>U: 成功返回令牌和有效期，失败不返回令牌
    else SDK 登录
        B->>S: 初始化客户端（账号、密码、tenant）
        S-->>B: 本地参数校验通过，返回客户端
        B->>S: 首次订阅或读写
        S->>N: 使用原生客户端认证
        N-->>S: 认证结果
        S-->>B: 继续处理请求，明确认证失败则报错
    end
    Note over A,N: 登录只确认身份，后续每次操作仍须检查权限
```

### 2. 定义配置模型

```mermaid
sequenceDiagram
    actor U as 运维脚本
    participant A as 适配层
    participant D as 全局规则库
    U->>A: 导入 port 约束
    A->>A: 检查运维权限、类型名和正则
    alt 导入失败
        A-->>U: 整批不写入，返回原因
    else 导入成功
        A->>D: 保存约束
        A-->>U: 已导入 port
        U->>A: 创建 machine 模型，machinePort 默认值为 443
        A->>D: 读取字段约束和父模型（如有）
        A->>A: 校验类型、默认值及父子字段关系
        alt 校验通过
            A->>D: 保存模型
            A-->>U: 创建成功
        else 校验失败
            A-->>U: 指出字段和原因，不保存模型
        end
    end
```

### 3. 维护配置实例

```mermaid
sequenceDiagram
    actor U as 有写权限的运维调用方
    participant N as Nacos
    participant P as 模型校验插件
    alt 新增或修改实例
        U->>N: 发布指定租户、组和 configId 的完整配置
        N->>N: 检查写权限，无权限则拒绝
        N->>P: 校验配置身份、分类、字段和值
        alt 校验通过且保存成功
            N-->>U: 发布成功
        else 校验不通过
            P-->>N: 拒绝发布
            N-->>U: 发布失败，不写入非法配置
        end
    else 删除实例
        U->>N: 删除指定实例
        N->>N: 检查删除权限，只删除目标实例
        N-->>U: 返回删除结果或权限错误
    end
```

### 4. 查询配置

```mermaid
sequenceDiagram
    actor B as 业务应用
    participant S as SDK
    participant A as 适配层
    participant N as Nacos
    alt 已知实例 ID
        B->>S: get(category, configId)
        S->>N: 在当前 tenant 对应的命名空间按组和 dataId 读取
        N-->>S: 返回授权内容或错误
        S-->>B: 分类匹配时返回内容和摘要，否则报告错误
    else 按分类查名单
        B->>S: list(selector)
        S->>A: GET /instances（tenant、selector、分页）
        A->>N: 按调用者权限查候选实例
        A-->>S: 按实际 category 过滤后的成员页
        S-->>B: 返回实例标识列表，不含配置正文
    end
```

### 5. 订阅配置变化

```mermaid
sequenceDiagram
    actor B as 业务应用
    participant S as SDK
    participant A as 适配层
    participant N as Nacos
    B->>S: subscribe(machine.virtual, callback)
    S-->>B: 返回订阅句柄
    B->>S: 等待首次全量配置（带超时）
    S->>A: 分页发现首批可读成员
    S->>N: 注册监听并读取首批配置
    alt 服务端完整同步成功
        S-->>B: 返回完整集合（可为空），来源 SERVER
    else 暂时不可用且允许恢复有效快照
        S-->>B: 返回完整快照，来源 CACHE，状态 DEGRADED
    else 明确拒绝或无可用数据
        S-->>B: 报告错误，不返回部分集合
    end
    par 定期刷新或重连后
        S->>A: HTTP GET /instances，发现可读的匹配成员
        A-->>S: 成员列表（可为空，订阅继续有效）
        opt 发现此前未监听的实例
            S->>N: 复用 gRPC 长连接注册监听并读取当前值
            S-->>B: UPSERT，交付实例当前配置
        end
    and 已监听实例变更
        N-->>S: 通过 gRPC 长连接通知变化
        S->>N: 查询最新状态
        S-->>B: 更新发 UPSERT，确认删除才发 DELETE
    end
    B->>S: unsubscribe(handle)
    S->>N: 注销不再需要的监听，保留其他订阅
```

### 6. 大版本升级

```mermaid
sequenceDiagram
    actor U as 运维脚本
    participant A as 适配层
    participant N as Nacos
    U->>U: 暂停常规写入和删除，等待在途操作结束
    Note over U,N: 读取和订阅照常
    loop 本次涉及的模型
        U->>A: 提交完整新模型
        A-->>U: 返回模型保存结果，保存成功不等于配置更新完成
        opt 已保存且有字段增删
            A->>N: 逐个受管租户读取精确匹配该分类的实例
            A->>A: 补缺失字段或移除已删字段，保留其他值
            A->>N: 仅重新发布内容有变化的实例
        end
        U->>A: 查询模型和配置更新状态
        A-->>U: 返回当前状态或失败原因
    end
    alt 所有模型和受影响配置均已更新成功
        U->>U: 恢复常规写入和删除
    else 任一项失败或未完成
        U->>U: 不恢复写入和删除，处理未完成项
    end
```

## 功能与接口设计

| 业务标识 | Nacos 映射 | 示例 |
|---|---|---|
| 租户 `tenant` | `namespaceId` | `demo` |
| 根分类 | `groupName` | `machine` 和 `machine.virtual` 同属 `machine` 组。 |
| 实例 `configId` | `dataId` | `provider1-vmachine001` 在租户和组内唯一。 |

完整 `category` 保存在正文中，用于匹配模型、校验和订阅过滤。首版沿用 Nacos 租户和组权限，同组子分类不单独授权。

### 功能1：模型和约束管理

模型和约束全局共享，不存租户字段，管理接口不传 `tenant`。类型名唯一标识约束，`category` 唯一标识模型。例如，运维只导入一次 `port` 和 `machine`，所有受管租户都使用这份定义。配置实例仍属于各自租户，读写和订阅权限不变。

以下是目标流程。管理员只通过 HTTP 管理约束和模型，不调用 SDK。先导入约束，再导入引用这些约束的模型。例如，先定义 `port` 类型，再给 `machinePort` 指定类型 `port` 和默认值 `"443"`。首版不支持删除模型或约束。

#### 1. 导入约束

```mermaid
sequenceDiagram
    actor U as 运维脚本/管理员
    participant A as 适配层 HTTP
    participant DB as PostgreSQL 规则库
    U->>A: POST /v3/admin/schema/add（file：约束 JSON）
    A->>A: 检查管理权限、文件内重名和正则语法
    alt 无权限或文件有误
        A-->>U: 返回原因，整批不写入
    else 检查通过
        A->>DB: 在同一事务中插入全部约束
        alt 已有同名类型
            DB-->>A: 唯一键冲突，整批回滚
            A-->>U: 409，返回重复的类型名
        else 提交成功
            DB-->>A: 已保存
            A-->>U: 201，data.types 为新增类型名列表
        end
    end
```

约束查询是独立调用，不要求先导入。以下示例均携带运维令牌。

```mermaid
sequenceDiagram
    actor U as 运维脚本
    participant A as 适配层 HTTP
    alt 查指定类型
        U->>A: GET /v3/admin/schema/get?type=port
        A-->>U: 200，返回 type、pattern、description；不存在则返回 404
    else 分页查询
        U->>A: GET /v3/admin/schema/list（可选 page、pageSize）
        A-->>U: 200，返回 items、page、pageSize、hasMore
    end
```

#### 2. 创建或修改模型

```mermaid
sequenceDiagram
    actor U as 运维脚本/管理员
    participant A as 适配层 HTTP
    participant DB as PostgreSQL 规则与任务库
    participant W as 自动更新已有配置
    participant N as Nacos
    alt 创建
        U->>A: POST /v3/admin/model/add（file：完整模型 JSON）
    else 修改
        U->>A: POST /v3/admin/model/update（file：完整新模型 JSON）
    end
    Note over U,N: 软件大版本升级期间，运维脚本只执行本次升级所需的写操作。所有模型及其受影响配置更新完成后，才恢复常规写入和删除。读取和订阅照常。
    A->>A: 检查管理权限和文件结构，不通过则直接返回
    A->>DB: 在事务中锁定模型族，读取版本、父子模型和约束
    DB-->>A: 返回当前定义与约束
    A->>A: 校验字段类型、默认值和父子字段关系
    alt 模型校验失败
        A-->>U: 指出具体字段和原因，不保存模型
    else 新建模型或仅修改默认值
        A->>DB: 保存模型版本，无需更新已有配置
        A-->>U: 创建返回 201，修改返回 200；返回 category、version，migration 为空
    else 模型增加或删除字段
        A->>DB: 同一事务保存新版本和待执行的配置更新任务
        A-->>U: 200，返回 category、version、migration；已有配置待更新
        W->>N: 逐个受管租户读取候选配置，按实际 category 精确匹配
        loop 每条匹配的配置
            W->>W: 缺失的新字段补默认值，已有值保留，只移除模型删掉的字段
            opt 内容有变化
                W->>N: 带读取时的 MD5 重新发布
                Note right of N: 只有发布成功才通知订阅者
            end
        end
        W->>DB: 记录配置更新结果，供管理员查询
    end
```

子模型的字段必须是父模型字段的子集，同名字段类型必须一致。父模型新增字段不会自动改变子模型；删除子模型仍在使用的字段会被拒绝。

模型查询也是独立调用。运维可以在模型保存后查配置更新进度，不需要在上传前查询版本。

```mermaid
sequenceDiagram
    actor U as 运维脚本
    participant A as 适配层 HTTP
    alt 查模型详情或配置更新进度
        U->>A: GET /v3/admin/model/get?category=machine.virtual
        A-->>U: 200，返回 model、version、migration；不存在则返回 404
    else 分页查询
        U->>A: GET /v3/admin/model/list（可选 page、pageSize）
        A-->>U: 200，返回分页结果，每项含 category、version
    end
```

#### 功能 1 接口清单（适配层 HTTP）

所有请求都需要全局运维权限，请求头为 `Authorization: Bearer <accessToken>`，不传 `tenant`。上传用 `multipart/form-data` 的必填字段 `file`；GET 参数放在查询串。成功响应统一为 `{"data": ...}`，下表列出 `data` 的内容。

| 用途 | 方法与完整路径 | 请求参数 | 成功响应 |
|---|---|---|---|
| 批量导入约束 | `POST /v3/admin/schema/add` | `file`：以类型名为键的 JSON；每项必填 `pattern`，`description` 可省略 | 201：`{types:[...]}`。有重名或非法正则则整批不写入 |
| 查一个约束 | `GET /v3/admin/schema/get` | `type`：完整类型名，如 `port` | 200：`{type,pattern,description}` |
| 查约束列表 | `GET /v3/admin/schema/list` | `page`、`pageSize`，均可选 | 200：按类型名排序，每项同约束详情 |
| 创建模型 | `POST /v3/admin/model/add` | `file`：含 `category` 和字段定义的完整 JSON，每个字段含 `type`、`value` | 201：`{category,version:1,migration:null}` |
| 修改模型 | `POST /v3/admin/model/update` | `file`：完整新模型，不传版本号 | 200：`{category,version,migration}`。只表示模型已保存，不表示已有配置已更新完成 |
| 查模型和配置更新状态 | `GET /v3/admin/model/get` | `category`：完整模型名，如 `machine.virtual` | 200：`{model,version,migration}`。无需更新已有配置时 `migration` 为 `null`；有任务时含 `targetVersion,status,lastError` |
| 查模型列表 | `GET /v3/admin/model/list` | `page`、`pageSize`，均可选 | 200：按 `category` 排序，每项为 `{category,version}` |

列表返回 `{items,page,pageSize,hasMore}`，页码从 1 开始，`pageSize` 默认 50、范围 1 至 200。空页返回 `items: []`。认证失败返回 401，无运维权限返回 403；文件或字段非法返回 400，查不到返回 404，重名或父模型字段仍被子模型引用返回 409。错误体含 `code`、`message`，可定位字段时附 `field`。首版不支持修改约束；`POST /v3/admin/schema/delete` 和 `POST /v3/admin/model/delete` 不执行删除，返回 501。

#### 数据设计

约束和模型各存一张全局表。配置实例继续由 Nacos 按租户保存，不另建实例表。

| 数据 | 唯一标识 | 保存什么 |
|---|---|---|
| 约束 `csc_constraint` | `type`（类型名） | `pattern`、`description`、`updated_by`（更新人）、`updated_at`（更新时间）。例如 `port` 的规则只存一次。 |
| 模型 `csc_model` | `category` | `parent_category`（主模型为空）、`fields`（JSONB）、`updated_by`（更新人）、`updated_at`（更新时间）。一个模型一行，不单独建字段表。 |


例如，`machine.virtual` 的 `parent_category` 是 `machine`，其 `fields` 可以是 `{"machinePort":{"type":"port","value":"443"}}`。这里的 `value` 是模型默认值，不是某个租户的实例值。保存前，适配层按 `type` 查询全局约束，并检查父子字段关系。

自动更新已有配置的执行状态单独记录，见[功能设计：职责与数据约定](./functional-design.md#1-职责与数据约定)。状态记录里的租户表示正在处理哪一批实例，不表示模型属于该租户。


### 功能2：鉴权和登录

HTTP 和 SDK 共用 Nacos 账号，不新增用户表或登录服务。以下是启用 Nacos 默认鉴权后的目标流程。登录只确认“你是谁”；每次操作能否执行，由服务端根据账号、资源和操作判断。

#### 1. HTTP 登录

运维脚本通过 HTTPS 调用适配层 `POST /v3/auth/login`，以表单提交 `username`、`password`，不需要 `tenant`。适配层将凭据转交给 Nacos 的 `POST /nacos/v3/auth/user/login`（默认上下文为 `/nacos`），不保存密码，也不自行签发令牌。成功时适配层返回 `{"data":{"accessToken":"<token>","tokenTtl":18000}}`（有效期单位为秒，以 Nacos 实际返回为准）。调用适配层管理接口时使用 `Authorization: Bearer <accessToken>`；不在 URL 或日志中记录口令和令牌。

```mermaid
sequenceDiagram
    actor U as 运维脚本
    participant A as 适配层 HTTP
    participant N as Nacos 登录接口
    U->>A: POST /v3/auth/login（表单 username、password）
    A->>N: POST /nacos/v3/auth/user/login（表单 username、password）
    alt 账号或密码错误
        N-->>A: 认证失败
        A-->>U: 401，不返回令牌
    else Nacos 认证服务不可用
        A-->>U: 503，不返回令牌
    else 登录成功
        N-->>A: accessToken 和 tokenTtl
        A-->>U: 200，返回 data.accessToken、data.tokenTtl
        U->>A: GET /v3/admin/model/get?category=machine
        Note over U,A: 请求头 Authorization: Bearer 加上登录返回的令牌
        A->>A: 验证令牌并检查全局运维权限
        alt 令牌无效或已过期
            A-->>U: 401，需要重新登录
        else 已登录但没有管理权限
            A-->>U: 403，没有全局运维权限
        else 允许操作
            A-->>U: 执行业务校验并返回操作结果
        end
    end
```

#### 2. SDK 登录

Java 和 Python 应用初始化客户端时提供服务地址、账号、密码和目标 `tenant`。SDK 负责获取和更新登录凭据，业务代码不需要先调用 HTTP 登录。访问配置实例时，SDK 将 `tenant` 映射为 Nacos 的 `namespaceId`；指定租户不代表获得该租户的权限。

```mermaid
sequenceDiagram
    actor App as 应用
    participant SDK as Java 或 Python SDK
    participant N as Nacos 登录接口
    participant S as 配置服务端
    App->>SDK: 初始化客户端（服务地址、username、password、tenant）
    SDK-->>App: 仅校验本地参数，返回客户端
    App->>SDK: 首次调用 get(category, configId) 读取实例
    Note over SDK,N: 复用 Nacos 原生认证，不调用适配层 POST /v3/auth/login
    SDK->>N: 原生登录（默认插件入口 POST /nacos/v3/auth/user/login）
    alt 登录失败
        N-->>SDK: 认证失败
        SDK-->>App: 报告认证失败，不以匿名身份继续
    else 登录成功
        N-->>SDK: 返回令牌和有效期
        SDK->>S: 携带登录凭据读取实例（namespaceId 取 tenant 的值）
        S->>S: 检查身份、目标资源与操作权限
        alt 有权限
            S-->>SDK: 继续业务处理，返回结果
        else 无权限
            S-->>SDK: 拒绝请求，不读写目标数据
        end
        SDK-->>App: 返回结果或错误
    end
```

管理账号可在授权范围内读、列举、订阅、写入和删除实例；开发账号只能读、列举和订阅。即使开发账号改用管理 SDK 或直接调用 HTTP，也不能写入。实例写权限不等于全局模型管理权限。

#### 功能 2 接口清单（登录与鉴权）

| 调用入口 | 调用方与入参 | 成功结果 | 失败处理 |
|---|---|---|---|
| `POST /v3/auth/login`（适配层，对外） | HTTP 客户端通过 HTTPS 提交表单 `username`、`password`，两项必填；不传令牌或租户 | 200：`{"data":{"accessToken":"<token>","tokenTtl":18000}}`。有效期单位为秒，示例值不是固定配置 | 缺参数返回 400；凭据错误返回 401；认证服务不可用返回 503。失败均不返回令牌 |
| `POST /nacos/v3/auth/user/login`（Nacos 默认鉴权插件） | 适配层用原生表单提交 `username`、`password`；`/nacos` 为默认上下文 | Nacos 签发 `accessToken` 并给出 `tokenTtl`，适配层不另发令牌 | 适配层区分认证失败与服务不可用，不回显凭据 |
| Java / Python SDK 客户端初始化（非 HTTP 管理接口） | 应用提供服务地址、账号、密码及目标 `tenant`；薄封装复用 Nacos 客户端认证，不调用 `/v3/auth/login` | 应用使用客户端操作授权范围内的实例，SDK 管理登录凭据，不要求业务代码取出令牌 | 认证失败报告错误，不降级为匿名访问；无资源权限时拒绝该次操作 |

鉴权不是单独的“查权限”接口。HTTP 调用方在后续受保护请求中携带 `Authorization: Bearer <accessToken>`；令牌失效需重新登录（401），权限不足需调整授权，重新登录不会扩大权限（403）。这些状态码是适配层约定，不要求原生 SDK 返回 HTTP 状态码。


| 验收前提 | 操作 | 预期结果 |
|---|---|---|
| 开启鉴权，运维账号有全局模型管理权限 | 调用适配层 `POST /v3/auth/login`，用返回的令牌查询模型；再用过期令牌查询 | 首次返回模型，第二次被拒绝；重新登录后可恢复访问 |
| 开启鉴权，账号密码错误 | 分别通过 HTTP、Java SDK 和 Python SDK 登录 | 均无法获得有效身份，也不能读取受保护配置 |
| 开发账号仅有租户 A 指定组的读权限 | 用 SDK 读该组实例，再尝试写同一实例及读取租户 B 的实例 | 读本组成功；写入和跨租户读取均被服务端拒绝，原配置不变 |


### 功能3 订阅配置功能

应用通过 SDK 订阅一类配置，不需要提前知道每个实例的 `configId`，也不需要调用 HTTP 订阅接口。例如，订阅 `machine.virtual` 后，应用先收到当前可读的虚拟机配置；以后新增虚拟机，下次成功刷新时也能收到，无需重新订阅。以下是目标行为，不是联调结果。

#### SDK 接口

| 接口 | 行为 |
|---|---|
| `handle = subscribe(selector, callback)` | 在初始化 SDK 时绑定的 `tenant` 内订阅。返回本地句柄不代表首次加载已完成；当前没有匹配实例也保持订阅。 |
| `handle.getInitialConfigs(timeout)` / `await handle.get_initial_configs(timeout)` | 一次返回完整集合 `configs`、来源 `source`、最近完整同步时间 `lastFullSyncTime` 和状态 `state`。集合可以为空；整体等待超时报告错误，不返回部分结果。 |
| `unsubscribe(handle)` | 停止该订阅的刷新和监听，不再启动新回调；已经开始的回调可以结束。 |

`selector` 按实例内容里的完整 `category` 匹配，而不是按 Nacos 组名匹配。`machine.virtual` 只选中这个分类，不选同组的 `machine`；`machine*` 按字符串前缀匹配，也会选中 `machineRoom`。管理档和开发档都能订阅，但服务端只允许读取当前账号在该租户有权查看的实例。

首批每项包含 `category`、`configId`、`content`、`digest`。此后新增或更新通过 `UPSERT` 交付同样的字段；确认删除时发 `DELETE`，只带实例标识。

Java 和 Python 均支持手动注册回调。Java 也可以通过 Spring Boot Starter 的 YAML 配置注册订阅，关闭 Spring 容器时取消订阅。

#### R1 首次加载与启动就绪（P0）

**交付边界（D2）：** 应用拿到首批完整集合即完成首次交付。SDK 不等待业务连接，不决定应用何时对外服务。各订阅独立交付，应用选择等待哪些订阅，Starter 暂不引入 `required`。虚拟机分类查询成功且为空时正常启动；所等待的订阅明确被拒绝或到期仍无完整结果时，SDK 报错，由应用处理启动失败，SDK 不终止进程。

**总时限（D4）：** 客户端创建时只校验本地参数，首次订阅或读写时才按需登录、建立并复用连接。每个订阅从调用 `subscribe()` 起独立计时，默认 10 秒，可配置。登录、建连、分页发现、注册监听、读取、重试与快照恢复共用这一时限。远程请求要为允许的快照恢复留出时间，调用等待接口只使用剩余预算。等待超时不等于退订，关闭句柄应结束等待并返回可识别的关闭错误。

1. 首次成功读完所有分页后，将这轮发现的可读成员去重，固定首批范围。此后新增成员不延长本次等待。
2. 对每个成员先注册监听再读取配置。交付前确认删除的成员从集合移除，读取超时不能当作删除。
3. 一次返回完整集合，不逐项回调初值，不让增量回调先于首批返回。暂记加载期间发生变化的实例，交付后重新读取、按摘要去重，只对差异发 `UPSERT` 或 `DELETE`。

例如，15 条配置已取齐，即使其中一台虚拟机离线也算交付成功。若只取到 14 条，既不能返回部分集合报成功，也不能从旧快照拼出第 15 条，按 R2 处理。

##### 调用时序

```mermaid
sequenceDiagram
    actor App as 业务应用
    participant S as Java 或 Python SDK
    participant A as 适配层
    participant N as Nacos
    App->>S: subscribe(selector, callback)
    Note over S: 开始计时，默认 10 秒
    S-->>App: 返回 handle
    App->>S: 等待首批配置（仅使用剩余时间）
    S->>N: 尝试认证并建立或复用 gRPC 长连接
    alt 在线加载成功
        S->>A: GET /instances，完整分页发现首批成员
        A-->>S: 可读且分类匹配的成员
        S->>N: 为首批成员注册监听并读取配置
        Note over S: 暂记期间发生变化的实例，不提前回调
        S-->>App: 一次返回完整集合（SERVER）
    else 临时故障且允许恢复完整有效快照
        S-->>App: 立即返回完整集合（CACHE，DEGRADED）
        S->>N: 后台恢复认证和监听
    else 临时故障且无可用快照
        S->>S: 在剩余时间内重试远程加载
        S-->>App: 成功返回完整集合，明确拒绝立即报错，到期未完成报超时
    else 明确拒绝登录或访问
        S-->>App: 立即报错，不回退快照
    end
    Note over App,S: 以下为成功交付后的流程，恢复后按差异通知
    S->>S: 对账加载期间的变化，仅交付差异
    par 定期刷新或重连后发现成员
        S->>A: HTTP GET /instances（tenant、selector、分页）
        A-->>S: 返回调用方可读的匹配成员
        opt 成功发现新成员
            S->>N: 通过 gRPC 注册该实例监听，读取当前配置
            S-->>App: UPSERT，交付当前配置
        end
    and 已监听实例发生变化（不等下一次 HTTP 刷新）
        N-->>S: 通过 gRPC 长连接发送实例变更通知
        S->>N: 查询该实例的最新配置
        N-->>S: 返回最新内容或确认实例已删除
        S-->>App: 内容更新发 UPSERT，确认删除发 DELETE
    end
    App->>S: unsubscribe(handle)
    S->>N: 注销不再需要的监听，其他订阅继续复用连接
```

`GET /instances` 只用于查询成员，不推送配置。一次分页超时或断线不等于实例被删除：SDK 保留已知成员，恢复后重新发现并补齐当前状态，不因超时发送 `DELETE`。

#### R2 本地快照与离线恢复（P0）

**D1：服务端优先。** SDK 在内存中维护当前订阅集合，在磁盘上长期保留最近一份完整有效的快照，供跨进程恢复。文件由 SDK 管理，不监听本地编辑，不支持离线发布、删除或向服务端回写。`sdk.get()` 始终表示远程读取。

##### 启动时如何选择数据源

| 服务端结果 | SDK 行为 |
|---|---|
| 取得完整集合，包括确认的空集合 | 返回 `source=SERVER`，更新内存及已启用的快照。空集合也要提交空清单，继续发现新成员。不能将权限过滤后的空列表推断为鉴权失败。 |
| 登录、建连、发现或读取时暂时不可达、请求超时 | 若允许离线启动且快照有效，立即整份交付 `source=CACHE`、`state=DEGRADED` 和原 `lastFullSyncTime`，不等待下一次远程重试。否则在剩余时间内重试远程加载，到期仍无完整结果则报超时。 |
| 明确拒绝登录、访问或已撤权 | 立即报错，禁止回退。已知撤权或删除后，不得用旧清单恢复相应数据。 |
| 返回内容不合法、身份不匹配或调用方取消 | 报告相应错误，不当作暂时断网。 |

启动重试次数和间隔由 SDK 内部管理。快照交付后转入后台重连，不再占用首次等待预算。离线启动不代表已在线认证；未认证时不执行远程受保护操作。

##### 缓存配置与时间语义

Java、Python 和 Starter 使用相同语义。以下为目标配置名称。

| 配置项 | 默认值 | 行为 |
|---|---|---|
| `csc.cache.enabled` | `true` | 是否读写文件快照。关闭时仅使用在线数据和进程内存。 |
| `csc.cache.directory` | 应用独立目录 | 可指定持久化路径，跨容器重建恢复时需保留该目录。 |
| `csc.cache.allow-offline-startup` | `true` | 允许临时故障时回退快照。关闭后即使有快照也必须在线获取首批配置。 |
| `csc.cache.max-age` | 未设置，即不限年龄 | 可设正时长，如 `24h`。只有超过该值才拒绝离线启动。 |

快照年龄 = 当前时间 − 该订阅的 `lastFullSyncTime`。每次成功完成全部分页和实例对账后更新该时间，即使内容没有变化。单实例更新、读取文件、重启和离线恢复均不刷新它，文件修改时间不参与判断。

`max-age` 只限制离线启动。超龄不删除文件，不清空运行中配置，不发 `DELETE`。完全离线时无法确认之后的变更、删除或撤权，必须在线确认的应用应关闭离线启动。

##### 文件组织和提交规则

- 按环境、集群、应用、调用身份和 `tenant` 隔离。每个 `group/configId` 一个逻辑实例文件，保存 Nacos 原始正文；每个 `selector` 一份清单。重叠订阅可以共享实例文件。不在快照中保存 SDK 登录口令或令牌。
- 清单记录格式版本、所属范围、`lastFullSyncTime` 和成员的 `group`、`category`、`configId`、摘要及文件引用。空清单表示已同步的空集合；缺失清单表示没有快照。
- 只加载清单引用的文件。校验格式、身份、租户、订阅范围、成员标识及正文摘要。引用缺失、文件损坏或摘要不符时，该订阅整份快照不可用。
- 首次完整同步后才提交清单。后续先持久化变更正文，再原子替换相关清单。删除时先移除引用，再清理无人引用的文件。保留仍被清单引用的版本，避免进程中断或重叠订阅混用版本，不保留无限历史。
- 部分远程读取失败不得覆盖完整快照。磁盘写入失败时继续交付在线结果并报告持久化失败，不把未提交的同步时间标到旧快照上。

##### 断线与恢复

运行中断线保留内存集合，进入 `DEGRADED` 时通知一次，持续重试不重复通知。仅适配层不可用时，已注册的 Nacos 监听仍处理变更。令牌到期时刷新；明确撤权时停止受影响的读取与监听并通知应用，不发伪删除。权限恢复后重新同步。

从缓存启动或运行中断线后，SDK 在后台持续重连。重新认证、分页发现成员、恢复监听并读回当前值，与已交付集合按实例和摘要对账。只交付新增、修改和确认删除，不重复初始化。完整同步后刷新快照，恢复正常时通知一次 `READY`。

**D4 恢复联调目标：** 单分类十几台虚拟机时，从 Nacos 和适配层均恢复可用起，目标在 30 秒内恢复监听并完成 SDK 对账，不含业务处理时间。超过 30 秒仍保留配置并继续重连。

#### R3 配置交付和业务生效（P0）

Nacos 确认保存表示**已发布**；应用取得首批集合或增量回调正常返回表示**已交付**。**业务是否生效**由应用验证。例如，应用收到新 IP 后可以先尝试建立新连接，成功后再切换，失败时保留旧连接并报告错误。回调正常返回不证明后续异步任务成功。确认删除后也由应用决定如何释放资源。

**D4 回调失败重试：** 按订阅和实例分别记录最近读到的摘要 `latestDigest` 和最近成功交付的摘要 `deliveredDigest`。回调抛出异常时报告错误，不推进成功交付标记，不向 Server 写回。应用回调须能处理重复交付。

- 失败后依次等待 1、2、4、8、16、32、60 秒，此后每 60 秒重试，不限制次数。每次先读回服务端最新状态，只交付仍需同步的变化。成功后重置退避，退订或关闭后停止重试。
- 退避期间保持监听和定期对账。若 V2 回调失败，读到 V3 后取消 V2 重试，仍需交付时立即调度 V3。相同摘要的重复通知不打断退避。已有回调在执行时按 R7 串行处理。明确撤权按 R2 处理。

#### R4 订阅状态与错误通知（P0）

建议句柄提供 `status()`、`onError` 或语言等价接口。状态至少包含订阅范围、首次加载是否完成、成员数、最近完整同步成功时间、最近错误类型和失败阶段。状态和日志不包含密码、令牌或配置正文。

| 状态 | 含义 |
|---|---|
| `INITIALIZING` | 正在首次加载。 |
| `READY` | 已成功完成同步，当前没有已知异常。 |
| `DEGRADED` | 正在使用离线快照，或发现、监听、读取或交付异常，正在尝试恢复。首次交付可能已完成。 |
| `FAILED` | 例如明确撤权，需要调用方处理。 |
| `CLOSED` | 已退订或客户端关闭，不再启动新回调。 |

首次交付与当前健康状况分开记录。一次成功的单实例读取不能将仍然失败的分类发现标为已恢复。

#### R7 回调隔离与资源释放（P1）

同一订阅内同一实例最多执行一个回调。期间的多次变化只保留最新状态，等当前回调结束后再交付，其他实例独立处理。单次回调超过 60 秒只告警一次，不强制中断，不因告警触发重试。若一直不返回，该实例的后续交付也会等待。首版不增加慢回调阈值或退避参数配置。

相同实例的多个订阅独立取消，最后一个订阅退出后释放底层监听。关闭时允许已开始的回调结束，停止新增回调并释放连接、线程和任务。

#### R8 分类发现与多节点可用性（P1）

**D5：** SDK 通过一个 Kubernetes Service 地址访问 Nacos，HTTP 和 gRPC 断线后仍通过该地址重连。后端节点选择由 Kubernetes 负责，SDK 不维护节点列表。适配层仍负责分类发现。

当前适配层每页都会重新扫描候选组并逐项读取详情，SDK 定期对账也会读回实例。同组 1000 个匹配实例、每页 100 个时，估算一轮发现可能产生约 10000 次详情查询。需实测首次就绪耗时、通知延迟、上游请求量及资源占用；优化重复扫描和注册时保留权限隔离、完整分类匹配和断线补偿。

#### 验收用例

| 前置条件 | 操作 | 预期结果 |
|---|---|---|
| 同租户、同组内各有一个 `machine` 和 `machine.virtual` 实例 | 精确订阅 `machine.virtual`，随后修改虚拟机配置 | 初始只收到虚拟机实例；改动后收到其新内容，不收到父分类实例 |
| 当前没有可读的匹配实例 | 订阅 `machine*`，随后在有读权限的组新增 `machineRoom` 实例；其他租户也新增同分类实例 | 订阅持续有效；下次成功刷新后只收到本租户可读的新实例 |
| 已订阅实例 A | 让一次成员查询超时，恢复后删除 A，收到删除回调后退订并新增匹配实例 | 超时不触发删除；确认 A 被删除后收到一次 `DELETE`；退订后不再启动新回调 |

### 功能4 配置管理功能

**大版本升级约定：** 运维脚本先等已发起的配置写入和删除结束，再执行本次升级。只有本次涉及的所有模型和受影响配置都更新成功，才允许下一次常规配置写入或删除，无论走 HTTP 还是管理 SDK。单个模型保存成功不代表整次升级完成；升级中断或失败时也不恢复写入。此约定由运维脚本保障，不新增接口锁，不影响读取和订阅。

本功能管理按租户保存的**配置实例**，不是功能 1 的全局模型。以 `tenant=demo`、`category=machine.virtual`、`configId=vm-001` 为例：Nacos 使用 `namespaceId=demo`、`groupName=machine`、`dataId=vm-001` 定位实例。内容中保留完整 `category` 和 `configId`。同租户同组内 ID 必须唯一；不能通过修改分类把旧实例变成另一个模型的实例。

#### D6 实例字段、升级兼容与大小限制

**普通发布（HTTP 和 SDK 通用）：** 新增和修改均提交完整实例。即使模型有默认值，缺字段或 `value: null` 时服务端模型插件也拒绝发布。空字符串 `""` 由字段约束决定是否接受。调用方可以在生成配置时显式填入默认值，SDK 和插件不自动补齐。模型升级任务仍按升级规则为存量实例补新增字段。

**升级期间的读取与订阅：** 允许新旧结构暂时共存。比如 15 台虚拟机中只有 5 台已新增 `zone`，在线首批仍返回 15 台，SDK 不等待迁移，也不给其余 10 台补值。后续只通知发生变化的实例。此规则不放宽普通发布的字段校验。

**单实例大小：** 沿用 Nacos 服务端的配置大小限制，SDK 和模型插件不另设上限。服务端拒绝时按 R6 报告，不截断配置，也不从通用拒绝推断超限。

#### 1. HTTP 侧

先按功能 2 登录，再使用调用者自己的凭据。单实例操作沿用 Nacos 原生 HTTP 接口，下表路径相对于 Nacos 上下文（默认 `/nacos`）；最后一项是适配层接口，使用业务参数 `tenant`。实例读写权限由服务端按租户、组和操作检查，不要求全局模型管理权限，也不能用适配层的运维身份代替调用者。

| 操作 | 方法与路径 | 入参 | 结果 |
|---|---|---|---|
| 新增或更新 | `POST /v3/admin/cs/config` | `namespaceId,groupName,dataId`，以及完整 JSON 字符串 `content`；条件更新时用请求头 `casMd5` 传上次读到的摘要 | 使用同一发布接口。只有响应成功且 `data:true` 才算发布成功；`data:false` 不能当作成功 |
| 读一个实例 | `GET /v3/admin/cs/config` | `namespaceId,groupName,dataId` | 返回详情，含 `content` 和 `md5`；不存在与没有权限分别处理 |
| 删除实例 | `DELETE /v3/admin/cs/config` | `namespaceId,groupName,dataId` | 删除指定实例，不删除模型或同组其他配置；检查原生返回结果 |
| 按组分页列举 | `GET /v3/admin/cs/config/list` | `namespaceId,groupName,dataId` 和原生分页参数 `pageNo,pageSize` | 返回候选实例；组为 `machine` 不代表每项的分类都是 `machine.virtual` |
| 按分类列举 | 适配层 `GET /instances` | `tenant,selector`；`page,pageSize` 可选 | 返回有权读取且实际分类匹配的 `{category,group,dataId}` 分页列表，不返回配置正文 |

```mermaid
sequenceDiagram
    actor U as HTTP 调用方
    participant N as Nacos
    participant P as 模型校验插件
    participant A as 适配层
    alt 新增或更新实例
        U->>N: POST /v3/admin/cs/config（实例标识、content）
        N->>N: 检查写权限，无权限直接拒绝
        N->>P: 按实际 category 校验身份、字段、类型和值
        alt 模型校验失败
            P-->>N: 拒绝发布
            N-->>U: data 为 false，不保存非法内容
        else 校验通过且保存成功
            N-->>U: data 为 true，通知相关监听者
        end
    else 读取或删除单实例
        U->>N: GET 或 DELETE /v3/admin/cs/config（实例标识）
        N-->>U: 按读或删权限返回详情、删除结果或错误
    else 查分类成员
        U->>A: GET /instances（tenant、selector、分页）
        A->>N: GET /v3/admin/cs/config/list，必要时 GET 单实例详情
        A-->>U: 按权限和实际 category 过滤后的分页结果
    end
```

#### 2. SDK 侧

Java 和 Python 提供相同的业务操作。初始化时绑定 `tenant` 和凭据，由薄封装完成 Nacos 参数映射。管理档可读写，开发档只读；换用管理 SDK 不会提高账号权限。

| 方法 | 可用档位 | 行为与返回 |
|---|---|---|
| `publish(category, configId, fields, expectedDigest)` | 管理 | 发布完整实例，区分新增和修改意图。条件与结果见 [R6](#r6-并发写入与结果不确定p0)。 |
| `get(category, configId)` | 管理、开发 | 返回 `{content,digest}`；检查实际分类，不把同组其他分类的内容作为命中 |
| `remove(category, configId)` | 管理 | 删除分类匹配的指定实例，不删除模型；不存在按已删除处理，无权限则报错 |
| `list(selector, page?, pageSize?)` | 管理、开发 | 复用 `GET /instances`，返回当前租户内有权读取的匹配成员 |
| `subscribe(selector, callback)` | 管理、开发 | 返回订阅句柄。通过句柄取得首批完整集合，随后回调增量；初始为空也保持订阅 |
| `unsubscribe(handle)` | 管理、开发 | 注销本地订阅和监听，之后不再启动新回调 |

```mermaid
sequenceDiagram
    actor U as 应用
    participant S as Java 或 Python SDK
    participant A as 适配层
    participant N as Nacos
    alt 单实例操作
        U->>S: get、publish 或 remove（category、configId 等）
        S->>N: 在 tenant 对应的 namespace 内访问 group、dataId
        N-->>S: 检查权限，发布另经模型校验，返回操作结果
        S-->>U: 返回内容、成功或错误
    else 分类订阅
        U->>S: subscribe(selector, callback)
        S-->>U: 返回订阅句柄
        U->>S: 通过句柄等待首批配置
        S->>A: GET /instances（tenant、selector），分页发现成员
        A-->>S: 当前可读且分类匹配的实例
        S->>N: 为匹配实例注册原生监听并读取当前值
        S-->>U: 返回首批完整集合，此后仅回调增量变化
        Note over S,N: 持续刷新成员，重连后重新发现；确认删除才发 DELETE，超时不算删除
        U->>S: unsubscribe(handle)
        S->>N: 注销相关监听
    end
```

#### R5 历史、回滚与审计（P0）

复用 Nacos 历史查询，按租户、组、实例和调用者权限展示历史详情及差异。模型版本、实例历史版本和内容摘要用途不同，摘要只用于内容比较及条件写入。

回滚前展示目标内容与当前内容的差异，以**当前摘要**执行 CAS 重新发布，成功后读回并验证订阅通知。历史内容缺少当前模型必需字段时拒绝直接回滚，先转换再校验。保留操作者、时间、目标实例、来源版本和结果，避免记录敏感内容。

#### R6 并发写入与结果不确定（P0）

**D3 写入约定：** 同一实例允许多个写入方。现有 `publish` 不带摘要时可能新增或覆盖。管理 SDK 的目标是区分以下两种操作，继续使用同一个 Nacos 发布接口，失败时不得降级为无条件覆盖。

| 写入意图 | 请求条件 | 冲突时的行为 |
|---|---|---|
| 新增 | SDK 暂用 `casMd5=NOT_EXISTS`（方案 B）。新实例没有旧正文，不能用新正文的摘要证明实例不存在。 | 已存在时不得覆盖。`NOT_EXISTS` 是本项目约定，不是 Nacos 官方协议，升级必须回归。 |
| 修改 | 必须提供修改所依据的旧正文摘要 `expectedDigest`（Nacos MD5），缺少摘要拒绝修改。 | 确认冲突后，调用方重读最新正文及摘要，在新内容上重新执行修改。不能只换摘要再提交旧正文。 |

| 结果 | 判定与处理 |
|---|---|
| `SUCCESS` | HTTP 和业务响应均成功，发布结果为 `data:true`。 |
| `REJECTED` | 服务端明确拒绝。仅收到 `data:false` 时保留通用拒绝，不猜测原因。 |
| `CONFLICT` | 仅在能确认版本冲突时返回；由调用方决定是否重算并重试。 |
| `UNKNOWN` | 例如写入后响应丢失。按原实例标识读回并核对目标内容，不能直接重发覆盖写。 |

**实现边界：** Nacos 3.3.1 的 Java 原生发布可能在插件拒绝写入时仍返回成功。当前 Java / Python 管理 SDK 改用 Nacos 原生 HTTP 接口发布，检查业务结果。若服务端只返回 `data:false`，SDK 可以确认拒绝，但不能据此区分模型校验失败和摘要冲突。

**实测与限制（IT-13）：** 在 Nacos 3.3.1、PostgreSQL 16 和模型插件环境中，两个 Python SDK 客户端并发新增同一 ID，20 轮均只有一方成功，读回与成功方一致。实例存在时，正确摘要可更新、过时摘要被拒绝。但 A 读取实例，B 删除并确认已不存在，A 再带删除前摘要修改，实例被重新创建。Nacos 的 `insertOrUpdateCas` 在记录不存在时走新增分支，不能保证只更新。

SDK 或前置插件查完后仍可能发生删除。数据源插件生成插入 SQL 时拿不到旧摘要。双插件传递写入意图依赖 Nacos 内部请求上下文和 Mapper 加载顺序，尚未验证；为保持原版部署和薄封装，暂不推进。

**删除也有并发窗口：** 管理 SDK 先读实例核对分类，再按租户、组和 ID 删除。原生删除不比较摘要。若两步之间同一 ID 被删除后重新创建，旧删除请求可能删掉新实例。此风险尚待验证，应与上述已复现的误重建分开验收。

#### 验收用例

| 前置条件 | 操作 | 预期结果 |
|---|---|---|
| 合法端口为 `443`，有管理写权限，监听已就绪 | 分别用 HTTP 和 SDK 发布端口 `70000` | 调用方看到失败，重读仍是 `443`，没有非法值回调 |
| 开发账号只可读租户 A 的指定组 | 查询授权实例，再尝试删除它或读取租户 B 的同名实例 | 首次读取成功；删除和跨租户读取被服务端拒绝，实例不变 |
| 同组内已有 `machine` 和 `machine.virtual` 实例 | 精确订阅 `machine.virtual`，新增一个该分类实例，再删除它 | 初次只交付匹配项；新实例被发现并交付，删除确认后收到一次 `DELETE` |

## 暂缓事项

| 编号 | 暂缓范围 | 已知边界 |
|---|---|---|
| D3 | 删除后能否主动复用 ID，如何防止旧请求误重建或误删 | [R6](#r6-并发写入与结果不确定p0) 已记录误重建实测。管理 SDK 暂不能承诺修改与删除并发时的严格隔离，IT-13 保持未验收。 |
| D6 | 是否由 CSC 管理业务密码、令牌及私钥，是否允许写入本地快照 | 尚未选定统一管理、外部引用或加密方案。R2 中禁止保存 SDK 登录凭据的规则不等于业务字段已有保护方案。 |

首版范围另有两项明确限制：不支持删除模型或约束，不为同组子分类单独授权。开发任务与扩展验收见 [TODO.md](./TODO.md#补充联调清单)。
