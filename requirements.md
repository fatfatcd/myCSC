# 配置中心设计

架构总览见 [4+1 视图](./architecture-4plus1.md)。

开发实施见[功能流程与详细设计](./functional-design.md)：包含管理接口、实例校验、模型变更后自动更新已有配置、两档 SDK 行为和验收用例。
## 原则
本配置中心是依照nacos作为基底，通过nacos plugin插件以及适配网关进行开发。SDK使用nacos client 3.X的SDK并进行封装即可。
## 1. 模型设计
本配置中心拥有配置建模功能。除此之外有约束配置的输入以及配置项的数值和类型。模型通过python脚本读取excel表格生成，这点先不考虑。
模型格式如下，后续可能会有更多配置项：
样例：这是一个主模型
``` json
{
    "category":"machine", // 固定字段，说明模型的名称
    "machineId": { // 为一个配置项，每一项的组织形式为 key:{"value":xx,"type":yy}
        "value": "machine001", // 模型中为默认值
        "type": "string"  // 说明类型
    },
    "machineIp": {
        "value": "123.123.123.123",
        "type": "ipv4"
    },
    "provider": {
        "value": "provider1",
        "type": "string"
    },
    "machinePort": {
        "value": "443",
        "type": "port"
    },
    ...// 可以添加更多字段
}
```
从主模型可以衍生多个子模型，子模型的配置项是主模型的子集，如：
``` json
{
    "category":"machine.virtual", // 固定字段，说明模型的名称，同时表示virtual是machine的衍生的子模型
    "machineId": { // 为一个配置项，每一项的组织形式为 key:{"value":xx,"type":yy}
        "value": "machine001", // 模型中为默认值
        "type": "string"  // 说明类型
    },
    "machineIp": {
        "value": "123.123.123.123",
        "type": "ipv4"
    },
    "machinePort": {
        "value": "443",
        "type": "port"
    },
    ...// 可以添加更多字段，但是配置项是主模型的子集
}
```
父模型增加字段，子模型可以选择增加或者不增加，这个在导入模型之前就能够确定下来。是一个约束。如子模型可以选择增加或者不增加。

此外，约束格样例如下
``` json
"port":{ // key值为类型，针对type 为 port类型的配置项进行校验约束
    pattern:"^(6553[0-5]|655[0-2][0-9]|65[0-4][0-9]{2}|6[0-4][0-9]{3}|[1-5][0-9]{4}|[1-9][0-9]{0,3}|0)$" // 约束
    description:"string" //说明
},
"ipv4":{
    pattern:"^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])$"
    description:"1-65535"
},
"string":{
    ...
},
...
```
模型可以进行实例化，即为配置对象实例。如我们拿上述的virtual生成一个配置实例。可以进行针对配置的存储和增删改查：
```json
{
    "configId": "provider1-vmachine001", // 实例化的时候生成的配置id
    "category":"machine.virtual", // 用于定位使用了哪个模型
    "machineId": { // 为一个配置项，每一项的组织形式为 key:{"value":xx,"type":yy}
        "value": "vmachine001", // 配置中可以自行填写
        "type": "string"  // 说明类型
    },
    "machineIp": {
        "value": "222.222.222.222",
        "type": "ipv4"
    },
    "machinePort": {
        "value": "443",
        "type": "port"
    },
    ...// 可以添加更多字段，但是配置项是主模型的子集
}

``` 
我们现在的配置服务除了能够进行配置管理之外，也能够进行配置模型管理。即模型的增加，删除，修改。

我们约定行为，先需要导入约束，再导入模型。模型导入的时候需要对默认值使用约束进行校验。若不存在相关约束，或者校验失败，需要返回失败结果并说明情况。

模型相关行为只能调用HTTP接口，不存在于SDK中。

模型通过HTTP接口进行增加，删除修改。

接口路径定义如下：
``` shell
/v3/admin/model/add // 后接一个multipart file，json形式
/v3/admin/schema/add // 同模型
```
增加模型和schema，首先要上传schema，然后再上传模型。模型的的默认值需要通过校验才能落库，否则不准落库。

``` shell
/v3/admin/model/delete // 首版不支持
/v3/admin/schema/delete // 首版不支持
```
删除模型和schema  // 行为过于复杂，先暂时不支持

``` shell
/v3/admin/model/update // 后接一个multipart file
```
每次更新，跟据模型的新字段，确认是否需要add上传新的约束。

同时对约束进行查重。若出现key值相同的约束，则不允许上传。

将更新后的模型文件上传，模型必须模型根据约束进行字段完整性和类型校验才能落库。

若有配置项使用的模型被更新，若增加了配置项，那么根据其模型实例化的配置对象实例，会默认自动更新配置，增加相关配置项，使用默认值填充，并推送；若减少了配置项，那么根据其模型实例化的配置对象实例，会默认更新配置，去掉相关配置项，并推送。

- 新增字段：比如 machine.virtual 新增 zone，默认值是 "east"。平台给使用这个模型的旧配置补上 zone: "east"，其他字段保持原值。
- 删除字段：比如从 machine.virtual 删掉 machinePort。平台也从这些旧配置中移除 machinePort，其他字段不动。

模型怎么改	平台怎么处理已有配置
* 加字段	缺这个字段就自动补上，使用模型设置的默认值。已经有值就保留，不覆盖。
* 删字段	自动删掉这个字段及其值。整条配置保留，其他字段不动。
* 只改默认值	不改已有配置。以后创建配置时，才使用新默认值。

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
        S->>N: 使用原生客户端认证
        N-->>S: 认证结果
        S-->>B: 可使用客户端，或报告认证失败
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
    par 首次加载、定期刷新或重连后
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

## SDK功能说明

### SDK 开发原则（薄封装）
应用的SDK分为两档，可以基于Nacos的SDK进行薄封装。

### SDK 订阅场景
1. 管理档SDK，能够对配置进行增删改查订阅，可以选中一个category，订阅其中的所有配置实例。同时对配置进行写的工作时，也需要使用进行模型校验。这块工作可以通过对nacos server的plugin进行开发扩展能力完成。
2. 开发挡SDK，能够对配置进行查看和订阅，可以选中一个category，如machine.virtual，或者模糊订阅machine*，前者是订阅machine.virtual的category下的所有实例化模型，，后者订阅category前缀为machine的即可。

可进行手动订阅和自动订阅。比如java举例，能够支持使用：
1. 一种是业务代码自己注册监听
2. 或是 Spring 的 Starter 根据配置帮助用户注册监听

使用服务端鉴权能力去进行校验，不在方法上进行校验。

### SDK 支持
支持python SDK以及java SDK。

### 分类订阅
应用可以订阅一类配置，不需要提前知道每个实例的 configId。例如，应用订阅 machine.virtual 时，租户里有两台虚拟机。应用应先收到这两台机器的当前配置。之后运维新增第三台，应用也应收到它的配置，不需要重新订阅。

### 订阅范围
管理档和开发档 SDK 都提供分类订阅。每次订阅只看当前租户内、调用者有权读取的实例。SDK 按实例的 category 判断是否匹配，不能只看 Nacos 的 group，因为父子分类可能共用同一个组。

整体的配置服务隔离分为三层：

1. `tenant` 层：业务侧的租户标识，对应 Nacos 的 `namespaceId`。
2. category层（group，如machine，machine.virtual，但是其中machine和machine.virtual视作同一个group中）
3. configInstance层（dataId，如provider1-vmachine001这样的）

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

自动更新已有配置的执行状态单独记录，见[功能设计：职责与数据约定](./functional-design.md#1-职责与数据约定)。状态记录里的租户表示正在处理哪一批实例，不表示模型属于该租户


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
    Note over SDK,N: 复用 Nacos 原生认证，不调用适配层 POST /v3/auth/login
    SDK->>N: 原生登录（默认插件入口 POST /nacos/v3/auth/user/login）
    alt 登录失败
        N-->>SDK: 认证失败
        SDK-->>App: 报告认证失败，不以匿名身份继续
    else 登录成功
        N-->>SDK: 返回令牌和有效期
        App->>SDK: 例如 get(category, configId) 读取实例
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
| `unsubscribe(handle)` | 停止该订阅的刷新和监听，不再启动新回调；已经开始的回调可以结束。 |

`selector` 按实例内容里的完整 `category` 匹配，而不是按 Nacos 组名匹配。`machine.virtual` 只选中这个分类，不选同组的 `machine`；`machine*` 按字符串前缀匹配，也会选中 `machineRoom`。管理档和开发档都能订阅，但服务端只允许读取当前账号在该租户有权查看的实例。

Java 和 Python 均支持手动注册回调。Java 也可以通过 Spring Boot Starter 的 YAML 配置注册相同订阅，关闭 Spring 容器时取消订阅。初始配置、新增实例和内容更新均通过 `UPSERT` 回调交付，包含 `category`、`configId`、`content`、`digest`；确认删除时发 `DELETE`，只带实例标识，不带内容。

#### 调用时序

```mermaid
sequenceDiagram
    actor App as 业务应用
    participant S as Java 或 Python SDK
    participant A as 适配层
    participant N as Nacos
    App->>S: subscribe(selector, callback)
    S-->>App: 返回 handle
    S->>N: 建立或复用 Nacos 客户端的 gRPC 长连接
    Note over S,N: 多个实例监听可共享连接，不为每个实例单独建连
    par 首次加载、定期刷新或重连后发现成员
        S->>A: HTTP GET /instances（tenant、selector、分页）
        A-->>S: 返回调用方可读的匹配成员
        opt 成功发现新成员（包括首次发现）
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

#### 验收用例

| 前置条件 | 操作 | 预期结果 |
|---|---|---|
| 同租户、同组内各有一个 `machine` 和 `machine.virtual` 实例 | 精确订阅 `machine.virtual`，随后修改虚拟机配置 | 初始只收到虚拟机实例；改动后收到其新内容，不收到父分类实例 |
| 当前没有可读的匹配实例 | 订阅 `machine*`，随后在有读权限的组新增 `machineRoom` 实例；其他租户也新增同分类实例 | 订阅持续有效；下次成功刷新后只收到本租户可读的新实例 |
| 已订阅实例 A | 让一次成员查询超时，恢复后删除 A，收到删除回调后退订并新增匹配实例 | 超时不触发删除；确认 A 被删除后收到一次 `DELETE`；退订后不再启动新回调 |



### 功能4 配置管理功能

**大版本升级约定：** 运维脚本先等已发起的配置写入和删除结束，再执行本次升级。只有本次涉及的所有模型和受影响配置都更新成功，才允许下一次常规配置写入或删除，无论走 HTTP 还是管理 SDK。单个模型保存成功不代表整次升级完成；升级中断或失败时也不恢复写入。此约定由运维脚本保障，不新增接口锁，不影响读取和订阅。

本功能管理按租户保存的**配置实例**，不是功能 1 的全局模型。以 `tenant=demo`、`category=machine.virtual`、`configId=vm-001` 为例：Nacos 使用 `namespaceId=demo`、`groupName=machine`、`dataId=vm-001` 定位实例。内容中保留完整 `category` 和 `configId`。同租户同组内 ID 必须唯一；不能通过修改分类把旧实例变成另一个模型的实例。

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
| `publish(category, configId, fields, expectedDigest?)` | 管理 | 发布完整实例。传摘要时执行条件发布；失败不降级为覆盖写。调用方必须能区分成功和拒绝 |
| `get(category, configId)` | 管理、开发 | 返回 `{content,digest}`；检查实际分类，不把同组其他分类的内容作为命中 |
| `remove(category, configId)` | 管理 | 删除分类匹配的指定实例，不删除模型；不存在按已删除处理，无权限则报错 |
| `list(selector, page?, pageSize?)` | 管理、开发 | 复用 `GET /instances`，返回当前租户内有权读取的匹配成员 |
| `subscribe(selector, callback)` | 管理、开发 | 返回订阅句柄。先交付现有成员，再发现新增成员；初始为空也保持订阅 |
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
        S->>A: GET /instances（tenant、selector），分页发现成员
        A-->>S: 当前可读且分类匹配的实例
        S->>N: 为匹配实例注册原生监听并读取当前值
        S-->>U: 以 UPSERT 回调交付当前配置
        Note over S,N: 持续刷新成员，重连后重新发现；确认删除才发 DELETE，超时不算删除
        U->>S: unsubscribe(handle)
        S->>N: 注销相关监听
    end
```

`machine.virtual` 是精确匹配，`machine*` 是字符串前缀匹配，也会匹配 `machineRoom`。Java 手动订阅和 Spring Boot Starter 使用同一套订阅逻辑；Python 使用手动订阅。

**实现边界：** 以上 SDK 是目标接口。Nacos 3.3.1 实测中，Java 原生发布可能在插件拒绝写入时仍返回成功，不能仅凭该返回值认定 `publish` 通过验收。如何可靠地向 SDK 调用方返回拒绝原因仍待确定，本节不指定新的写入路径。

#### 验收用例

| 前置条件 | 操作 | 预期结果 |
|---|---|---|
| 合法端口为 `443`，有管理写权限，监听已就绪 | 分别用 HTTP 和 SDK 发布端口 `70000` | 调用方看到失败，重读仍是 `443`，没有非法值回调；Java SDK 的调用方结果是已知待解决项 |
| 开发账号只可读租户 A 的指定组 | 查询授权实例，再尝试删除它或读取租户 B 的同名实例 | 首次读取成功；删除和跨租户读取被服务端拒绝，实例不变 |
| 同组内已有 `machine` 和 `machine.virtual` 实例 | 精确订阅 `machine.virtual`，新增一个该分类实例，再删除它 | 初次只交付匹配项；新实例被发现并交付，删除确认后收到一次 `DELETE` |

## 决策

1. **发布结果（需求已定，缺陷未修复）：** 服务端拒绝写入时，`publish()` 必须向调用方报告失败。Nacos 3.3.1 的 Java 原生发布路径可能误报成功，该项尚未通过验收；修复方式未定。
2. **大版本升级（运维约定）：** 升级期间只执行本次升级所需的写操作，读取和订阅照常。只有本次涉及的所有模型及其受影响配置全部更新成功，运维脚本才开始下一次常规配置写入或删除；中断或失败时不恢复。由脚本保障，不新增接口锁。
3. **子分类鉴权（首版暂缓）：** 沿用 Nacos 的租户和组权限，不为同组内的子分类单独授权。完整 `category` 用于模型匹配、校验和订阅过滤，不是独立的权限边界。
