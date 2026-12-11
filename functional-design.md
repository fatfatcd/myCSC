# 配置中心：功能流程与详细设计

运维先导入字段约束，再导入模型。管理 SDK 每次发布配置，都要经过 Nacos 服务端校验。例如，模型要求 `machinePort` 是端口，调用者传入 `"70000"`，插件就拒绝发布。开发 SDK 继续读取上一次发布成功的值。

**当前能用到哪一步？** [首版插件](./model-plugin/README.md)在启动时读取本地规则快照。下面的管理接口、数据库读写、实例迁移和 SDK 封装是待开发的设计，不是 Nacos 已经提供的接口。当前修改快照需要重启节点。接入数据库后，新模型用于后续发布；存量实例由后台任务逐个更新。

## 1. 职责与数据约定

登录和权限检查见[功能 2：鉴权和登录](./requirements.md#功能2鉴权和登录)。HTTP 调用方使用适配层 `POST /v3/auth/login`，由适配层调用 Nacos 登录并返回令牌。Java 和 Python SDK 复用 Nacos 客户端认证，不调用这个封装接口。两者使用同一套 Nacos 身份，权限均由服务端检查。

目标环境是 Nacos Server 3.3.1 和 PostgreSQL。Excel 转模型文件不在本次范围内。模型和约束由适配层写入 PostgreSQL 业务表；插件使用只读权限查规则。配置实例仍由 Nacos 发布和保存。不要假设服务端插件能直接取得 Nacos 的数据库连接。

| 组件 | 负责 | 不负责 |
|---|---|---|
| 适配层 | 管理 HTTP 接口、校验模型、执行实例迁移；提供按分类发现实例的只读接口 | 不直接修改 Nacos 配置表 |
| Nacos Server | 租户与读写鉴权、配置发布/删除、读取和变更通知 | 不实现父子模型管理 |
| 服务端 Before 插件 | 对受管配置的新增、更新执行同一份内容校验 | 不自行落库、不自行推送 |
| Java / Python 封装 SDK | 管理档读写，开发档只读；封装分类发现和单实例监听 | 不持有数据库凭据，不提供模型管理方法 |

配置实例用业务参数 `tenant` 区分租户，访问 Nacos 时映射为 `namespaceId`。模型和约束全局共享，不存租户字段。用 `category` 选模型。取分类第一个点号前的名称作为 Nacos `group`。例如 `machine` 和 `machine.virtual` 都写入 `machine` 组。

注意：`configId` 就是 `dataId`。它在同一租户的整个组内唯一，不是只在子分类里唯一。创建时分配一次，重试和迁移都沿用原 ID。不要用 `category` 代替租户或组权限。

业务侧只需保存三类记录；实例内容仍以 Nacos 为准，不再复制一张实例表：

| 记录 | 唯一键 | 必需内容 |
|---|---|---|
| 约束 `csc_constraint` | `type` | `pattern`、`description`、`updated_by`、`updated_at`；所有租户共用一份规则 |
| 模型 `csc_model` | `category` | `parent_category`（主模型为空）、`fields`（JSONB，按字段名保存类型和默认值）、服务端记录的递增 `version`、`updated_by`、`updated_at` |
| 迁移任务 | 租户、category、目标 version | 新增/删除字段、状态、最近错误；供失败重跑和查询 |

首次导入约束或模型、以及后续修改模型时，服务端随记录一并保存 `updated_by`（最近一次成功写入的认证账号，脚本调用时为脚本账号）和 `updated_at`（该次写入时间，PostgreSQL `timestamptz`）。调用方无需传入这两个字段，写入失败不改变原值。

## 2. 约束管理：先定义类型

**涉及的接口：不使用 SDK。** 导入用 `POST /v3/admin/schema/add`，详情和列表分别用 `GET /v3/admin/schema/get`、`GET /v3/admin/schema/list`。首版不支持修改或删除约束。

```mermaid
sequenceDiagram
    actor U as 管理员
    participant A as 适配层
    participant DB as 规则库
    U->>A: 上传全局约束 JSON
    A->>A: 鉴权、检查文件内重名、编译正则
    alt 权限或文件校验失败
        A-->>U: 返回失败原因，不写入
    else 校验通过
        A->>DB: 在同一事务插入全部类型
        alt 已有同名类型
            DB-->>A: 唯一键冲突，整批回滚
            A-->>U: 返回重复的类型名
        else 提交成功
            DB-->>A: 已提交
            A-->>U: 返回新增类型名
        end
    end
```

管理员一次可以上传多个类型。适配层先编译所有正则，再用一个事务写入。管理员随后可以按类型名查规则，也可以分页查看清单。

注意：文件内有重复键、正则写错或库里已有同名类型，整批都不写。匹配时检查完整字符串，不截取子串。`"443"` 是字符串，JSON 数字 `443` 不是。首版不覆盖或删除已有约束；要保留两种规则，就用两个类型名。

## 3. 模型管理：校验定义，再决定是否迁移

**涉及的接口：不使用 SDK。** 新增和修改分别调用 `POST /v3/admin/model/add`、`POST /v3/admin/model/update`。查详情和配置更新状态用 `GET /v3/admin/model/get`，查模型清单用 `GET /v3/admin/model/list`。父子模型和默认值检查由适配层完成，不调用 Nacos。首版不支持删除模型。

```mermaid
sequenceDiagram
    actor U as 管理员
    participant A as 适配层
    participant DB as 规则与任务库
    U->>A: 通过运维脚本直接上传完整模型
    Note over U,A: 软件大版本升级期间，运维脚本等本次所有模型和受影响配置都更新成功，才恢复常规写入和删除。
    A->>A: 校验管理权限与文件结构
    A->>DB: 在事务中锁定模型族，读取模型及字段约束
    DB-->>A: 当前版本、父子模型与规则
    A->>A: 核对字段子集、类型与默认值
    alt 校验失败
        A-->>U: 返回具体字段和原因，不保存模型
    else 新增模型
        A->>DB: 提交版本 1
        A-->>U: 已创建，无迁移任务
    else 更新但无字段增删
        A->>DB: 提交新版本
        A-->>U: 返回版本，已有实例不变
    else 更新涉及字段增删
        A->>DB: 同一事务提交新版本和待迁移任务
        A-->>U: 返回版本与任务状态，实例尚待迁移
    end
```

1. 先建父模型。再导入子模型，只写子模型需要的字段。适配层检查每个字段在父模型中是否存在、类型是否相同、默认值是否通过约束。
2. 运维脚本统一上传完整的新模型，无需先查询或提交版本号。适配层在事务内检查父子关系，保存时记录新版本。对同根分类的修改串行处理。
3. 只改默认值，不改现有实例。增加或删除字段时，适配层在保存模型的事务里建迁移任务。父模型新增字段不会自动加进子模型。

注意：`category` 和 `configId` 是保留名。父模型不能删除子模型仍在用的字段。首版不支持改模型名、原地改字段类型或自动重命名字段。要换字段，先加新字段并搬走旧值，最后再删旧字段。

### 模型变更后自动更新已有配置

模型增删字段后，平台逐个受管租户自动更新已有配置。每个租户只更新实际 `category` 与模型完全相同的实例，不修改子分类或其他分类，也不把数据写到别的租户。

- **模型加字段**：例如新增 `zone`，默认值是 `east`。缺少 `zone` 的配置补上 `zone=east`；已有 `zone=west` 的保留 `west`。
- **模型删字段**：例如删除 `machinePort`，任务只删这个字段和值，保留整条配置和其他字段。
- **只改默认值**：例如把 `zone` 的默认值从 `east` 改为 `west`。不建任务，不把已有配置里的 `east` 改成 `west`。新建配置采用默认值时才用 `west`。

任务只重新发布实际改过的配置，由 Nacos 通知订阅方。没有变化的配置不重新发布。

**涉及的 SDK 接口（后台任务调用，应用不调用）：**

1. 找实例：复用适配层的分类发现逻辑，用 Nacos 运维 SDK 的 `ConfigMaintainerService.listConfigs(...)` 分页列出候选实例，按实际 `category` 精确匹配。
2. 读当前值：用 `ConfigService.getConfig(GetConfigRequest)` 取内容和 MD5。MD5 是本次读取的内容摘要，不是模型版本。
3. 写新值：用 `ConfigService.publishConfigCas(dataId, group, content, casMd5)`，传入上一步读到的摘要。内容没变就不调用。没有摘要或目标已删时，不能改用普通发布。

```mermaid
sequenceDiagram
    participant W as 适配层迁移任务
    participant DB as 任务库
    participant N as Nacos Server
    Note over W,N: 大版本升级期间仅执行升级所需的写操作，读取和订阅照常
    W->>DB: 领取任务
    W->>N: 分页查询并筛选精确分类的实例
    loop 逐实例处理，摘要冲突时限次重试
        W->>N: 读取最新内容和摘要
        N-->>W: 当前实例或未找到
        alt 实例已删除或已符合新模型
            W->>W: 跳过，不重建、不重复发布
        else 需要增删字段
            W->>W: 补缺失的新字段，移除已删字段，保留其他值
            W->>N: 带旧摘要条件发布，走同一 Before 校验
            N-->>W: 成功、摘要冲突或错误
            Note over W: 冲突时重读重算，不做无条件覆盖
        end
    end
    alt 全部处理成功且复查无待变更实例
        W->>DB: 标记完成
    else 不可恢复错误或重试耗尽
        W->>DB: 记录失败原因，保留任务供重跑
    end
```

后台轮询任务表。任务带读取时的内容摘要发布；遇到并发修改，重读再算。重启后可以从头扫描，内容没变就跳过。

注意：更新模型成功不代表迁移完成。迁移期间允许读到旧结构。任务失败时记录原因，不回滚已经更新的实例。任务完成前不接受该模型的下一次更新。

**为什么大版本升级期间要暂停常规写入和删除：** Nacos 3.3.1 的 [insertOrUpdateCas](./nacos-3.3.1/config/src/main/java/com/alibaba/nacos/config/server/service/repository/extrnal/ExternalConfigInfoPersistServiceImpl.java#L263-L275) 在目标不存在时会尝试新增。如果任务读到 A 后另一个请求删除了 A，重新发布可能把 A 建回来。因此，运维脚本等在途写操作结束后开始升级，只执行升级所需的配置修改（包括失败后重跑）。恢复条件按整次升级判断，不按单个模型判断。这是运维约定，不是模型接口的校验条件。

## 4. SDK 写入：校验的是配置实例

**涉及的 SDK 接口：**下表左侧是计划提供的管理档封装，右侧是本地 Nacos 3.3.1 的 Java 接口。Python 封装提供相同的业务行为；这里不把 Java 方法名当作 Python 原生接口名。

| 功能 | 应用调用 | 封装内部调用 |
|---|---|---|
| 新增或覆盖实例 | `publish(category, configId, fields)` | `ConfigService.publishConfig(dataId, group, content, "json")` |
| 比较已有实例的摘要后发布 | 先 `get(category, configId)`，再 `publish(category, configId, fields, expectedDigest)` | `getConfig(GetConfigRequest)` 取摘要，再用 `publishConfigCas(...)` 写入；不是“仅更新、不新增”接口 |
| 发布前校验 | 不需要应用再调用接口 | Nacos Server 在写入前调用 `ConfigChangePluginService.execute(request, response)`。这是服务端插件接口，不是客户端 SDK 方法 |

```mermaid
sequenceDiagram
    participant S as 管理 SDK
    participant N as Nacos Server
    participant P as Before 插件
    participant DB as 规则库
    S->>N: 发布完整实例，可带预期摘要
    alt 无租户或组写权限
        N-->>S: 拒绝写入
    else 有写权限
        N->>P: 同步执行发布前校验
        P->>DB: 按分类读取全局模型，按类型名读取约束
        DB-->>P: 规则或读取错误
        P->>P: 核对实例身份、字段集合、类型和值
        P-->>N: 通过或返回拒绝原因
        alt 校验失败或规则不可用
            N-->>S: 返回对应错误，不落库、不通知
        else 条件发布时摘要冲突
            N-->>S: 返回冲突，调用者重读
        else 发布成功
            N->>N: 持久化配置并触发原生变更通知
            N-->>S: 发布成功
        end
    end
```

管理 SDK 提交完整实例。普通发布时，实例不存在就新增，已存在就更新。只改一个字段也要先 `get`，在当前内容上改值，再带摘要发布。漏传字段不是“保留旧值”。

插件先核对 `configId` 和 `dataId`，再核对分类和组。随后按服务端模型逐项检查字段、类型和值。调用者把 `port` 改写成 `string` 也不能绕过校验。适配层导入模型时应复用同一套值校验。已有实例不允许改分类；本地快照插件尚未实现这项检查。

注意：超时后先用原 ID 查询，不要换 ID 再发。规则库不可读时拒绝发布，不要把它报成用户填错字段。所有节点都要开启 [Before 插件](https://nacos.io/docs/latest/plugin/config-change-plugin/)。开放 HTTP、RPC 写入前分别验证拦截结果。批量导入和灰度发布未验证前不开放。

## 5. SDK 读取、删除与订阅

**读取和删除涉及的 SDK 接口：** 两档 SDK 的 `get(category, configId)` 都调用 `ConfigService.getConfig(GetConfigRequest)`，从结果取内容和摘要，再检查分类。只有管理档提供 `remove(category, configId)`：先用同一个读接口核对分类，匹配后才调用 `ConfigService.removeConfig(dataId, group)`。如果读到的实例属于其他分类，不调用删除接口。

| SDK 行为（示意方法名） | 管理档 | 开发档 | 调用者可观察的结果 |
|---|---|---|---|
| `publish` 新增或更新 | 允许 | 禁止 | 成功、校验失败或并发冲突 |
| `get(category, id)` | 允许 | 允许 | 返回内容和摘要；不存在或实际分类不匹配则返回未找到 |
| `list(selector)` | 允许 | 允许 | 返回匹配实例的身份列表，可分页；空列表不是错误 |
| `remove(category, id)` | 允许 | 禁止 | 核对分类后按 Nacos 身份删除；不存在视为目标已达成 |
| `subscribe(selector, callback)` / `unsubscribe(handle)` | 允许 | 允许 | 返回订阅句柄；取消后释放该订阅的监听和定时任务 |

```mermaid
sequenceDiagram
    actor U as 调用方
    participant S as 封装 SDK
    participant N as Nacos Server
    U->>S: get 或 remove（仅管理档可删除）
    S->>N: 按 namespace、根 group、dataId 读取
    N-->>S: 鉴权后的读取结果
    alt 读取失败（含无权限）
        S-->>U: 返回错误，不当作未找到
    else 实例不存在
        S-->>U: 读返回未找到，删除视为已完成
    else 实际分类不匹配
        S-->>U: 读返回未找到，删除被拒绝
    else 读取命中
        S-->>U: 返回内容与摘要
    else 删除命中
        S->>N: 请求原生删除，由服务端校验删除权限
        N-->>S: 返回结果，仅删除成功时触发通知
        S-->>U: 返回删除结果
    end
```

读和删都不做模型校验。即使迁移失败，运维也能读取或清理旧实例。SDK 删除前先读实际分类，分类不符就报错。

注意：Nacos 原生删除不比较摘要。不要把删掉的 ID 分配给其他分类。开发档必须使用只读凭据，不能只靠 SDK 隐藏写方法。

### 分类发现与订阅

**三种接入方式，同一套订阅行为。** Java 和 Python 都提供薄封装，两端都支持管理档和开发档。管理档能读写实例，开发档只读。权限由服务端判断，SDK 不靠方法名或本地开关鉴权。

| 接入方式 | 谁注册监听 | 谁取消监听 |
|---|---|---|
| Java 手动 | 应用调用 `subscribe("machine.virtual", handler)`，保留返回的句柄 | 应用调用 `unsubscribe(handle)` |
| Java Spring Boot Starter | 应用在 YAML 声明 `selector` 和回调 Bean 名。Starter 在 Bean 就绪后调用同一个 Java `subscribe` | Spring 容器关闭时，Starter 按句柄调用 `unsubscribe` |
| Python 手动 | 应用通过 Python 封装传入相同的 `selector` 和回调。封装使用 Python 原生客户端，不调用 Java 服务 | 应用退出时取消订阅，释放监听和刷新任务 |

Starter 配置示例（本项目拟提供的键，不是官方 Nacos `dataId` 配置）：

```yaml
csc:
  subscriptions:
    - selector: 'machine*'
      handler: machineHandler
```

Starter 找不到 `machineHandler` 时应报告配置错误，不静默跳过。Starter 把每台机器的事件交给回调，不把不同实例的 `machinePort` 合并成同一个 Spring 属性。Python 和 Java 使用同一发现接口和事件字段；下表的原生方法名以 Java 3.3.1 为例。Python 客户端版本需实际验证注册、重连和取消行为。

**涉及的 SDK 接口：** 管理档和开发档相同。Nacos 单实例监听接收的是 `dataId` 和 `group`，不是 `machine*` 这样的分类条件。

| 功能 | 应用调用 | SDK 或适配层接下来调用什么 |
|---|---|---|
| 列出匹配实例 | `list(selector, page, pageSize)` | SDK 请求适配层 `GET /instances`。适配层用运维 SDK `ConfigMaintainerService.listConfigs(...)` 分页查询；需要读取内容判定分类时，再用 `ConfigService.getConfig(GetConfigRequest)` |
| 开始订阅 | `subscribe(selector, callback)` | SDK 复用 `list` 的发现逻辑。对每个新成员先调 `ConfigService.addListener(dataId, group, listener)`，再调 `getConfig(GetConfigRequest)` 取初始值 |
| 收到变更或断线重连 | 不需要应用再次调用 `subscribe` | 收到单实例通知后用 `getConfig(GetConfigRequest)` 重读。重连或定时刷新时重新分页发现成员；新成员补监听，确认删除的成员移除监听 |
| 取消订阅 | `unsubscribe(handle)` | SDK 停止刷新，用注册时保存的同一个 `listener` 调 `ConfigService.removeListener(dataId, group, listener)` |

Java 原生方法可查本地源码：[ConfigService](./nacos-3.3.1/api/src/main/java/com/alibaba/nacos/api/config/ConfigService.java)、[ConfigMaintainerService](./nacos-3.3.1/maintainer-client/src/main/java/com/alibaba/nacos/maintainer/client/config/ConfigMaintainerService.java)。

SDK 先向适配层查询匹配的实例，再为每个实例注册 Nacos 监听。适配层按调用者的读权限分页查询配置，用内容里的 `category` 过滤。SDK 不需要 Nacos 管理凭据。列表查询和迁移也使用这个查找方法，首版不另建实例索引。

注意：`machine.virtual` 只匹配这个模型。`machine*` 按字符串前缀匹配，连 `machineRoom` 也会命中，不能只扫描 `machine` 组。

```mermaid
sequenceDiagram
    participant U as 应用
    participant S as 封装 SDK
    participant A as 适配层发现接口
    participant N as Nacos Server
    U->>S: subscribe（精确分类或前缀，回调）
    S-->>U: 订阅句柄
    loop 首次发现、定时刷新或断线重连
        S->>A: 分页获取当前匹配成员
        A-->>S: 成员列表或错误
        alt 全部分页成功
            loop 首次发现或新加入的成员
                S->>N: 先注册监听，再读取当前值
                N-->>S: 当前内容和摘要
                S-->>U: UPSERT 初始值
            end
            opt 成员消失且已确认删除
                S->>N: 注销该实例监听
                S-->>U: DELETE
            end
        else 暂时不可用
            S->>S: 保留原监听和快照，退避重试
        else 权限撤销
            S-->>U: 报告无权限，停止读取和派发
        end
    end
    opt 订阅有效期间收到实例变更（独立于刷新）
        N-->>S: 实例发生变化
        S->>N: 串行重读当前状态
        N-->>S: 当前值与摘要，或确认已删除
        S-->>U: 状态变化时回调 UPSERT 或 DELETE
    end
    U->>S: unsubscribe（句柄）
    S->>N: 注销剩余监听
    S->>S: 停止刷新，不再派发新回调
```

两档 SDK 共用订阅代码。同一实例的初次读取和变更通知串行处理。内容摘要变了才回调。空分类也保留订阅，下次刷新时可以发现新实例。

注意：分页没读完，不比较成员清单。超时不发送 `DELETE`。权限被撤销时停止读取并报告错误。订阅用来看当前状态；两次刷新之间创建又删除的实例可能看不到。

## 6. 接口详细设计

### 适配层 HTTP

下表中的模型与约束管理路径都接在 `/v3/admin` 后。SDK 使用实例发现接口，不调用模型管理接口。配置发布、读取和删除仍走 Nacos 原生客户端。

模型和约束管理接口使用全局运维凭据，不传 `tenant`。上传接口用 `multipart/form-data` 提交 `file`，GET 参数放在查询串。列表从 `page=1` 开始，`pageSize` 默认 50，范围 1 到 200。成功响应为 `{"data": ...}`。列表的 `data` 固定为 `{items,page,pageSize,hasMore}`，空页返回 `items: []`。

| 方法和路径 | 入参 | 成功时 `data` 的内容 |
|---|---|---|
| `POST /schema/add` | `file`：类型名到约束的 JSON 对象 | 201，`{types:[...]}`；全部写入后才返回 |
| `GET /schema/get` | `type`：精确类型名 | 200，`{type,pattern,description}` |
| `GET /schema/list` | `page,pageSize` 可选 | 200，每项与 `schema/get` 一致，按类型名排序 |
| `POST /model/add` | `file`：完整模型 JSON | 201，`{category,version:1,migration:null}` |
| `POST /model/update` | `file` | 200，`{category,version,migration}`；只表示模型已提交 |
| `GET /model/get` | `category`：模型全名 | 200，`{model,version,migration}`；`model` 与上传格式相同 |
| `GET /model/list` | `page,pageSize` 可选 | 200，每项为 `{category,version}`，按分类名排序 |
| `POST /schema/delete`、`POST /model/delete` | 首版不接受删除 | 501，`NOT_SUPPORTED`，不写库 |

`GET /instances` 须传 `tenant` 并具有该租户的读权限。必填 `selector`，只接受精确分类或结尾带一个 `*` 的非空前缀；分页同上。适配层先过滤权限和分类，再按 `group,dataId` 排序分页。每项只返回 `{category,group,dataId}`，不返回实例内容。扫描失败返回错误，不返回部分成功的清单。

### 从导入到查询的例子

1. 上传约束文件，例如 `{"string":{"pattern":".+","description":"非空字符串"}}`。`pattern` 必填，`description` 可省略，默认为空字符串。
2. 上传父模型文件：`{"category":"machine","machineId":{"type":"string","value":"m1"}}`。子模型使用相同结构。接口从分类的最后一个点号推导父模型，例如 `machine.virtual` 的父模型是 `machine`。
3. 修改 `machine` 时，把完整新模型作为 `file` 上传。例如新增 `zone` 字段，默认值为 `east`。请求和响应如下（`model-v2.json` 是修改后的完整文件）：

```sh
curl -H "Authorization: Bearer $TOKEN" \
  -F file=@model-v2.json "$ADAPTER/v3/admin/model/update"
```

```json
{"data":{"category":"machine","version":2,"migration":{"targetVersion":2,"status":"PENDING","lastError":null}}}
```

4. 运维用 `GET /v3/admin/model/get?category=machine` 查最近一次配置更新的整体状态。没有任务时 `migration` 为 `null`。任务状态为 `PENDING`、`RUNNING`、`SUCCEEDED` 或 `FAILED`。全部受管租户处理完成才算成功。失败时看 `lastError`，修正原因后重跑原任务，不重新上传模型。

### SDK 方法

初始化 SDK 时绑定 `tenant` 和凭据。下面是 Java 和 Python 封装共用的调用约定，不是 Nacos 原生方法签名。

| 方法 | 入参和返回值 | 调用方怎么处理 |
|---|---|---|
| `publish(category, configId, fields, expectedDigest?)` | `fields` 是完整字段对象，例如 `{"machinePort":{"type":"port","value":"443"}}`；SDK 补上 `category` 和 `configId`。成功无返回值 | 不带摘要为新增或覆盖；带摘要为条件发布。冲突后读最新内容，不自动无条件重发 |
| `get(category, configId)` | 返回 `{content,digest}`，`content` 是含身份字段的完整实例 | `digest` 原样传回条件发布。查不到报 `NOT_FOUND`，不是返回空对象 |
| `remove(category, configId)` | 成功无返回值；实例已不存在也算成功 | 分类不符就报冲突；无权限不能当作已删除 |
| `list(selector, page?, pageSize?)` | 返回与 `GET /instances` 相同的分页数据 | `hasMore` 为真才继续取下一页 |
| `subscribe(selector, callback)` | 返回本地 `handle`；回调事件含 `kind,category,configId`。`UPSERT` 带 `content,digest`；`DELETE` 不带内容 | 收到初始值也按 `UPSERT` 处理。拿到句柄不表示初次加载已完成 |
| `unsubscribe(handle)` | 停止刷新并注销监听，无返回值 | 同一句柄可重复取消。已开始的回调可以结束，不再启动新回调 |

注意：模型的 `version` 用于更新模型，实例的 `digest` 用于更新配置，不能互换。开发档只提供 `get/list/subscribe/unsubscribe`。

### 错误与重试

适配层错误体示例：`{"code":"INVALID_VALUE","message":"端口必须在 1 到 65535 之间","field":"machinePort"}`。`field` 仅在能定位字段时返回。下表中的 HTTP 状态只适用于适配层，不改变 Nacos 的原生返回格式。

| HTTP | 错误码示例 | 调用者动作 |
|---|---|---|
| 400 | `INVALID_ARGUMENT`、`INVALID_VALUE` | 修正文件、字段或分页参数后再提交 |
| 401 / 403 | `UNAUTHENTICATED` / `FORBIDDEN` | 更新凭据或申请权限，不循环重试 |
| 404 | `NOT_FOUND` | 核对租户、名称和依赖模型 |
| 409 | `ALREADY_EXISTS`、`MODEL_IN_USE`、`MIGRATION_PENDING` | 重名先查询；有引用先改子模型；有任务先查状态 |
| 501 | `NOT_SUPPORTED` | 不重试 |
| 503 | `UNAVAILABLE` | 查询可退避重试。写请求先查当前版本或内容，不能假定上次没写入 |

注意：SDK 只有在 Nacos 明确返回失败原因时才映射成字段错误或并发冲突。底层只返回发布失败时，SDK 返回通用发布失败并保留原始信息，不猜原因。

## 7. 验收用例

| 验收场景 | 预期结果 |
|---|---|
| 一批约束中有重名或非法正则；模型引用未定义类型或默认值非法 | 整个对应导入失败，指出类型或字段，不留下半成品 |
| 主模型新增字段，子模型未选；主模型试删子模型仍使用的字段 | 前者不改变子模型，后者被拒绝 |
| 模型已存在，运维脚本不查询或提交版本号，直接上传仅修改合法默认值的完整模型 | 更新成功，模型使用新默认值，已有配置不变 |
| SDK 和 HTTP 分别发布合法实例，再将端口改为 `70000` 或伪造类型 | 首次发布可读，非法更新失败，监听者读不到非法值 |
| 运维脚本增删模型字段，配置更新中断后串行重跑 | 只补缺失字段、只移除已删字段；已合规的实例不重复发布 |
| 大版本升级涉及模型 A、B；A 及其配置已更新，B 的配置更新失败。脚本修复原因并重跑 B | 失败期间不启动下一次常规配置写入或删除；A、B 及其受影响配置全部更新成功后才恢复 |
| 开发档直接请求写接口；租户 A 读取租户 B 同名实例 | 服务端拒绝，不能靠替换 SDK 绕过权限 |
| 同时订阅 `machine.virtual`、`machine*`，之后新增实例及新分类 | 首次交付已有成员；后续仅各自匹配的订阅收到变化 |
| 实例删除、订阅断线、一次分页超时、取消订阅 | 删除只交付一次；重连能补齐现状；超时不误报删除；取消后无新回调 |

以下用例在 Nacos 3.3.1 + PostgreSQL 上执行。订阅用例分别用 Java 手动、Spring Starter 和 Python 手动跑一遍。它们是验收条件，不是已通过的测试结果。

| 编号 | 前置条件 | 操作 | 预期结果 |
|---|---|---|---|
| TC-01 初始交付与新增 | A、B 属于 `machine.virtual`，同组的 P 属于 `machine` | 精确订阅 `machine.virtual`；初始交付后新增同分类 C | 初始只收到 A、B；下一次成功刷新后收到 C 的 `UPSERT`，不需要重新订阅 |
| TC-02 空分类与前缀 | 租户内没有匹配实例，开发凭据只能读本租户指定组 | 订阅 `machine*`；在可读组新增匹配项，在不可读组和其他租户也创建匹配项 | 订阅保持有效；只交付有读权限的匹配项，列表也不泄露其他实例名 |
| TC-03 变更和退出 | 正在监听 A | 修改 A，等待回调；删除 A，等待回调；取消订阅或关闭 Spring 容器后新增 B | 分别收到 A 的 `UPSERT`、`DELETE`；退出后不再启动回调 |
| TC-04 写入拦截 | 合法配置端口为 `443`，订阅已就绪 | 管理凭据从 HTTP、SDK 分别写入 `70000`；开发凭据直接尝试合法写入 | 前两次被模型校验拒绝，后一次被服务端鉴权拒绝；重读仍为 `443`，无非法变更通知 |
| TC-05 删除后更新模型 | 同分类有 A、B 两个实例，B 缺少待新增字段，订阅已就绪 | 运维脚本删除 A，等删除完成后提交新增字段的模型，再等待已有配置更新完成 | A 不会重建；B 补上字段默认值，订阅者收到 B 的变更 |
