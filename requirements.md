# 配置中心设计

架构总览见 [4+1 视图](./architecture-4plus1.md)。

开发实施见[功能流程与详细设计](./functional-design.md)：包含管理接口、实例校验、模型变更迁移、两档 SDK 行为和验收用例。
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
/v3/admin/ns/model/add // 后接一个multipart file，json形式
/v3/admin/ns/schema/add // 同模型
```
增加模型和schema，首先要上传schema，然后再上传模型。模型的的默认值需要通过校验才能落库，否则不准落库。

``` shell
/v3/admin/ns/model/delete // 接上模型的名称
/v3/admin/ns/schema/delete
```
删除模型和schema  // 行为过于复杂，先暂时不支持

``` shell
/v3/admin/ns/model/update // 后接一个multipart file
```
每次更新，跟据模型的新字段，确认是否需要add上传新的约束。

同时对约束进行查重。若出现key值相同的约束，则不允许上传。

将更新后的模型文件上传，模型必须模型根据约束进行字段完整性和类型校验才能落库。

若有配置项使用的模型被更新，若增加了配置项，那么根据其模型实例化的配置对象实例，会默认自动更新配置，增加相关配置项，使用默认值填充，并推送；若减少了配置项，那么根据其模型实例化的配置对象实例，会默认更新配置，去掉相关配置项，并推送。

新增字段：比如 machine.virtual 新增 zone，默认值是 "east"。平台给使用这个模型的旧配置补上 zone: "east"，其他字段保持原值。
- 删除字段：比如从 machine.virtual 删掉 machinePort。平台也从这些旧配置中移除 machinePort，其他字段不动。

模型怎么改	平台怎么处理已有配置
加字段	缺这个字段就自动补上，使用模型设置的默认值。已经有值就保留，不覆盖。
删字段	自动删掉这个字段及其值。整条配置保留，其他字段不动。
只改默认值	不改已有配置。以后创建配置时，才使用新默认值。


对于模型行为我们希望将模型和约束另外存在一张数据库表格中。由一个适配层来首先控制模型的逻辑。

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
    Before -->|读取租户内的模型与约束| Rules
    Before -->|不通过| Reject
    Before -->|通过| Publish
    Publish -->|持久化实例| Config
    Entry -->|查询或监听| Listen
    Publish -->|发布成功后触发变更通知| Listen
    Listen -.->|通知订阅者| Manager
    Listen -.->|通知订阅者| Reader
```

图中重点展示新增、更新与订阅路径。管理档删除实例仍走 Nacos 鉴权和删除流程，不走新增/更新校验。按 `category` 精确或前缀订阅时，封装 SDK 需要发现匹配的实例并维护监听集合，不能仅按共享的 `group` 区分父子分类。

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

1. tanent层（即nacos的namespace）
2. category层（group，如machine，machine.virtual，但是其中machine和machine.virtual视作同一个group中）
3. configInstance层（dataId，如provider1-vmachine001这样的）
