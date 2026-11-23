# ZoneAwareClusterInvoker 与主备机房流量切分

> 模块：`dubbo-cluster`
> 核心类：`org.apache.dubbo.rpc.cluster.support.registry.ZoneAwareClusterInvoker`
> 适用版本：Dubbo 3.3

## 1. 定位

`ZoneAwareClusterInvoker` 属于 `cluster.support.registry` 子包，是一种**面向多注册中心订阅（multi-subscription）**的集群策略。

它和普通的 `FailoverCluster` / `FailfastCluster` 不是一个层次的概念：

| 集群类型 | 作用对象 | 解决的问题 |
|---------|---------|-----------|
| Failover / Failfast / Forking 等 | 单注册中心下的多个 Provider | 调用级容错、重试、负载均衡 |
| ZoneAware | 多个注册中心 | 在多个注册中心之间做流量分发 |

也就是说，`ZoneAwareClusterInvoker` 的 `invokers` 列表里每一个元素都是**代表"一个注册中心"的子 `ClusterInvoker`**（通常内部是 Failover），而不是单个 Provider。

## 2. 何时启用

触发点在 `dubbo-config-api/.../ReferenceConfig.java:705-713`。当一个服务引用配置了**多个注册中心**时，Dubbo 默认采用 `zone-aware` 策略：

```java
if (registryUrl != null) {
    // for multi-subscription scenario, use 'zone-aware' policy by default
    String cluster = registryUrl.getParameter(CLUSTER_KEY, ZoneAwareCluster.NAME);
    invoker = Cluster.getCluster(registryUrl.getScopeModel(), cluster, false)
            .join(new StaticDirectory(registryUrl, invokers), false);
}
```

调用包装层次：

```
ZoneAwareClusterInvoker(StaticDirectory)            ← 选注册中心
   └─ FailoverClusterInvoker(RegistryDirectory)     ← 每个注册中心一个，内部做容错/路由
        └─ 真正的 Provider Invoker
```

## 3. doInvoke 四段式选路策略

`ZoneAwareClusterInvoker.doInvoke`（`ZoneAwareClusterInvoker.java:67`）按优先级顺序选择一个子注册中心 Invoker 调用，四级短路：

### 3.1 preferred 硬优先（71-76 行）

```java
for (Invoker<T> invoker : invokers) {
    ClusterInvoker<T> clusterInvoker = (ClusterInvoker<T>) invoker;
    if (clusterInvoker.isAvailable()
            && clusterInvoker.getRegistryUrl().getParameter(PREFERRED_KEY, false)) {
        return clusterInvoker.invoke(invocation);
    }
}
```

带 `preferred=true` 的注册中心总被首选，**直接短路后续逻辑**。

### 3.2 zone 同区域匹配（78-106 行）

- 从 `RpcContext.getClientAttachment()` 取请求附带的 `REGISTRY_ZONE` 与 `REGISTRY_ZONE_FORCE`。
- 若未带 zone，且 SPI 加载到了名为 `default` 的 `ZoneDetector` 扩展（构造函数 58-62 行），则调用 `zoneDetector.getZoneOfCurrentRequest()` / `isZoneForcingEnabled()` 探测当前请求所属 zone。
- 找到 zone 后，遍历选择 `ZONE_KEY` 匹配的注册中心。
- 若 `force=true` 且同 zone 无可用注册中心/Provider，**抛 `IllegalStateException`**（注意是 `IllegalStateException` 而非 `RpcException`，语义表示路由冲突），不 fallback 到其他 zone。

> 开箱即用时 `ZoneDetector` 为 `null`（`@SPI` 无默认名，只有显式注册名为 `default` 的实现才会被加载），第 2 步的探测分支不会走，只能靠调用方在 RpcContext attachment 里塞 `registry_zone`。

### 3.3 按权重负载均衡（108-112 行）— 比例切分发生在这里

```java
Invoker<T> balancedInvoker = select(loadbalance, invocation, invokers, null);
if (balancedInvoker != null && balancedInvoker.isAvailable()) {
    return balancedInvoker.invoke(invocation);
}
```

使用普通 `LoadBalance`（默认 `RandomLoadBalance`），从每个子 `ClusterInvoker` 的 registry url 读 `weight` 参数做加权随机选择。

### 3.4 兜底首个可用（114-121 行）

连负载均衡都没选到可用的，取第一个 `isAvailable()` 的；全不可用则抛 `RpcException("No provider available ...")`。

## 4. 主备机房按比例切流

### 4.1 配置方式

`RegistryConfig` 提供两个相关字段（`dubbo-common/.../config/RegistryConfig.java:186-191`）：

```java
private Boolean preferred;   // 硬优先：true 的注册中心总被首选
private Integer weight;      // 权重：仅在无 preferred 时生效
```

`weight` 的 javadoc 原文：

> Affects traffic distribution among registries, useful when subscribing to multiple registries. Takes effect only when no preferred registry is specified.

示例（主 8 : 备 2）：

```xml
<dubbo:registry id="primary" address="zookeeper://..." weight="80"/>
<dubbo:registry id="backup"  address="zookeeper://..." weight="20"/>
```

Spring Boot：

```yaml
dubbo:
  registries:
    primary:
      address: zookeeper://...
      weight: 80
    backup:
      address: zookeeper://...
      weight: 20
```

### 4.2 生效前提

要让 weight 比例切分生效，必须同时满足：

- ❌ 不设 `preferred=true`（否则第 3.1 步短路，权重永不生效）
- ❌ 请求不带 `registry_zone`，或未开 `force=true`（否则第 3.2 步钉死在对应 zone）
- ✅ 走到第 3.3 步

### 4.3 注意事项

1. **粒度是"注册中心级"，不是"机房内 Provider 级"**。weight 决定的是"这次调用落到哪个注册中心去发现 Provider"，落到之后注册中心内部的 Provider 选择走该注册中心自己的 failover + 负载均衡。所以主备比例是**入口侧的统计比例**。

2. **比例是统计意义上的**。`RandomLoadBalance` 是加权随机，单次调用是概率命中，不是严格轮询。80:20 在小样本下会波动；要严格比例可换 `RoundRobinLoadBalance` 配合权重，建议压测验证。

3. **权重的本质是"选注册中心"，不等于机房内 Provider 数量比例**。

## 5. weight 能否动态修改

**结论：开箱即用不能热更新。** registry 的 `weight` 在 refer 时一次性读进 registry URL，之后不再刷新。

### 5.1 为什么不能动态改

数据流：

1. `ReferenceConfig.init()` 调 `ConfigValidationUtils.loadRegistries(...)`（`ConfigValidationUtils.java:217`）。
2. 其中 `AbstractConfig.appendParameters(map, config)` 把 `RegistryConfig.weight` 通过反射读出，**拼进 registry URL**。
3. 该 URL 交给 `RegistryProtocol.refer()`，生成每个注册中心的子 `ClusterInvoker`，其 `getRegistryUrl()` 持有这份 URL。
4. `ZoneAwareClusterInvoker` 第 3.3 步 `select(loadbalance, ...)` 读的正是该 url 上的 `weight`。

三个不可热更的点叠加：

| 阻断点 | 位置 | 说明 |
|--------|------|------|
| `refresh()` 只跑一次 | `ConfigValidationUtils.java:218` `if (!config.isRefreshed()) config.refresh()` | 首次刷新后 `refreshed` 置 `true`（`AbstractConfig.java:736`），配置中心再推新值也不重读 |
| URL 不可变 | `URL` 类 | Dubbo 的 `URL` 是不可变对象，`weight` 写进去即固定 |
| StaticDirectory 不订阅变更 | `ReferenceConfig.java:713` | `ZoneAwareClusterInvoker` 包的是 `StaticDirectory`，持固定子 invoker 列表，不像 `RegistryDirectory` 那样订阅 provider 推送 |

因此在配置中心把 `dubbo.registries.primary.weight` 从 80 改成 0，**运行中的实例不会感知**，需重启或重新 refer。

### 5.2 动态切比例的可选方案

按推荐度从高到低：

#### 方案 A：自定义 Cluster，按接口在 ZK 配置机房切流比例（推荐，已实现）

> 说明：初稿曾建议用 `ZoneDetector` SPI。但 `ZoneDetector` 接口只返回 zone 字符串、用于"同 zone 路由"，做不了比例切分；真正合适的载体是替换 `ZoneAwareCluster` 自身的选路逻辑。已按此实现。

**业务模型**（主备机房按比例切流，面向接口 + 方法两级粒度）：

- 以 `preferred=true` 的机房为**基线**，默认承接 100% 流量。
- 在配置中心（ZK / Apollo / Nacos，走 Dubbo `DynamicConfiguration`）配置**非 preferred 机房**的流量百分比，支持**接口级默认** + **方法级覆盖**两级。
- 配置值就是"切给该机房的流量比例"，整个接口总流量 = 100；**剩余流量回灌 preferred**。
- `preferred=true` 机房**不允许显式配权重**（配了也忽略）；权重**只来自配置中心**，不读 `RegistryConfig` 的静态 `weight`。
- selected 机房挂了**不切换**，调用报错冒上来（preferred 和非 preferred 对称）——比例不因机房降级而漂移。

新增 `cluster.support.registry.dynamic` 子包，5 个类：

| 类 | 作用 |
|----|------|
| `RoomWeightConfig` | 值类型：持接口级权重 map + 方法级权重 map，提供 `resolveWeight(method, registryId)`（方法级 > 接口级 > `DEFAULT_SC=-1`，-1 表示未配置/永不命中） |
| `RoomWeightProvider` | 权重来源 SPI（`@SPI("dynamic-configuration")`），`getRoomWeights(configKey, scopeModel)` 返回 `RoomWeightConfig` 快照 |
| `DynamicConfigurationRoomWeightProvider` | 默认实现：以 `<serviceKey>.cluster-traffic` 为 key、`group=dubbo` 从 `DynamicConfiguration` 读取，按 key 注册 `ConfigurationListener` 热更新缓存；parse 支持接口级 + 方法级两种条目 |
| `PreferredTrafficClusterInvoker` | 选路核心：阈值匹配选"最近"机房、preferred 必须存在并兜底、**不检查 isAvailable** |
| `PreferredTrafficCluster` | Cluster SPI，名称 `preferred-traffic` |

**选路算法**（`doInvoke`，每次调用按当前接口 + 当前方法的配置，采用"阈值/最近机房"匹配，非精确加权随机）：

1. `configKey = getUrl().getColonSeparatedKey() + ".cluster-traffic"`，读 `RoomWeightProvider` 取 `RoomWeightConfig`。
2. `methodName = invocation.getMethodName()`；`sc = ThreadLocalRandom.current().nextInt(100) + 1`，取值范围 `[1,100]`。
3. 遍历子注册中心 invoker：preferred 的记下、跳过；非 preferred 的取 `REGISTRY_CLUSTER` id，用 `weights.resolveWeight(methodName, clusterId)` 解析权重 `w`（方法级 > 接口级 > `DEFAULT_SC=-1`）。
4. 若 `sc <= w` 且 `w` 比已记录的更小（`chosedWeight > w`），则记下该 invoker 为候选、更新 `chosedWeight = w`。即选**满足 `sc <= w` 里 `w` 最小**的那个机房（阈值最近），**与 invokers 迭代顺序无关**。
5. 遍历结束后**先检查 preferred 必须存在**，否则抛 `RpcException`（配置错误，确定性）。
6. 若选中了备机房（`chosedInvoker != null`）→ 返回它；否则兜底走 preferred。
7. 全程**不检查 isAvailable**：机房挂了照样打进去，错误冒上来（与老 rpc 架构一致，比例不因降级漂移）。

**流量换算**（`sc∈[1,100]`，闭区间 `sc <= w`）：

- 未配置 / `ak:0` → `w` 为 -1 或 0，`sc<=w` 永不成立 → **0%**（摘流 = 删条目或配 0，二者等价）。
- `ak:30` → sc∈[1,30] → **精确 30%**；`ak:99` → 99%；`ak:100` → 100%。
- 单备机房场景：`ak:N` → 备机房 N%、preferred 吃剩余 `(100-N)%`。
- 多备机房场景（阈值最近语义）：小阈值的机房先吃满，大阈值的机房吃"超过小阈值但不超过自己"的那段。如 `backupA:30,backupB:40`（A 阈值更小）→ A=sc∈[1,30]=30%、B=sc∈[31,40]=10%、preferred=sc∈[41,100]=60%。**不要给两个机房配相同阈值**，否则后迭代的那个永远拿不到流量。

**边界处理**（已与需求方确认）：

- 非 preferred 机房挂了：保留份额、调用报错（与 preferred 对称，不切换不漂移）。
- `w=0` 或未配置：不参与选路（0%），与摘流等价。
- 多备机房阈值相同：先迭代的胜出，另一个饿死——属配置约束，文档/注释已警示。

**SPI 注册**：

- `META-INF/dubbo/internal/org.apache.dubbo.rpc.cluster.Cluster`：`preferred-traffic=...PreferredTrafficCluster`
- `META-INF/dubbo/internal/...RoomWeightProvider`：`dynamic-configuration=...DynamicConfigurationRoomWeightProvider`

**接入配置**（多注册中心订阅时，给每个 registry 设 `cluster=preferred-traffic`，并给主机房设 `preferred=true`）：

XML：

```xml
<dubbo:registry id="primary" address="zookeeper://..." preferred="true" cluster="preferred-traffic"/>
<dubbo:registry id="backup"  address="zookeeper://..." cluster="preferred-traffic"/>
```

Spring Boot（`application.yml`）：

```yaml
dubbo:
  application:
    name: ${spring.application.name}

  registries:
    c3:                                   # 主机房（primary）
      address: zookeeper://127.0.0.1:2181
      timeout: 30000
      cluster: preferred-traffic          # 多注册中心选路走本实现
      preferred: true                     # 主机房：吃剩余流量
      use-as-config-center: true          # 让这台 ZK 兼任配置中心，切流规则存在这台
    ak:                                   # 备机房（backup）
      address: zookeeper://127.0.0.1:2182
      timeout: 30000
      cluster: preferred-traffic
      # preferred / weight 都不用设；权重只来自 ZK 配置

  consumer:
    parameters:
      threadpool: virtual
    registry: c3,ak                       # 逗号分隔 = 同时订阅两个机房
  provider:
    registry: c3                          # provider 只注册到主机房
```

要点：
- **两个 registry 都要带 `cluster: preferred-traffic`**。`ReferenceConfig` 多注册中心选 cluster 时取的是"最后一个 registry url"的 `cluster` 参数（`ReferenceConfig.java:708`），两个都标最稳妥。
- **只有主机房设 `preferred: true`**；备机房不要设。
- **配置中心必须有**（否则 `DynamicConfigurationRoomWeightProvider` 读不到规则，退化为 100% 走 preferred）。上面用 `use-as-config-center: true` 让主机房 ZK 兼任；也可单独配 `dubbo.config-center.address`。配置中心指向哪台 ZK，规则就配在哪台。
- **规则 value 里的机房 id 必须与 `registries:` 下的 key 一致**（如 `c3` / `ak`），因为 `REGISTRY_CLUSTER` 参数取的就是 `RegistryConfig.getId()`。
- 消费方引用无需额外配置——`consumer.registry: c3,ak` 已让所有 `@DubboReference` 默认订阅两个 registry，多注册中心订阅自动走 `preferred-traffic`。如需个别引用单独指定：`@DubboReference(registry = {"c3", "ak"})`。
- **不需要也不读** registry 的静态 `weight`。

`ReferenceConfig` 在多注册中心场景读 `registryUrl.getParameter(CLUSTER_KEY, ZoneAwareCluster.NAME)`（`:708`），由于每个 registry url 都带了 `cluster=preferred-traffic`，整个多注册中心订阅会走本实现。

**动态比例配置**（推到配置中心，遵循 Dubbo 治理规则 key 规范）：

- key = `<serviceKey>.cluster-traffic`，其中 `serviceKey = url.getColonSeparatedKey()` = `接口:版本:分组`（版本/分组为空时是 `接口::`）
- group = `dubbo`（`DynamicConfiguration.DEFAULT_GROUP`）
- ZK path = `/dubbo/config/dubbo/<serviceKey>.cluster-traffic`

即和 `.condition-router` / `.tag-router` 同级、同 group，命名规范一致，将来 dubbo-admin 可按服务寻址直接操作。

**内容格式**（同一节点内，逗号或换行分隔；`#` 开头的行是注释）：

- 接口级默认：`registryId:weight`
- 方法级覆盖：`methodName.registryId:weight`

```
# ZK path: /dubbo/config/dubbo/com.foo.BarService::.cluster-traffic
# node data (value):
backup:30
findOrder.backup:50
createOrder.backup:0
```

**解析规则**：方法级条目优先于接口级；未列出的方法走接口级默认；阈值按当前调用方法单独算（`sc <= w`，`sc∈[1,100]`）。

**效果**（上例）：

| 方法 | backup | primary(preferred) |
|------|--------|--------------------|
| 默认（未列出） | 30% | 70% |
| `findOrder` | 50% | 50% |
| `createOrder` | 0% | 100% |

- 接口级示例：`backup:30` → 全接口 30% 切 backup、70% 走 primary。切回推送 `backup:0`（或删节点）即恢复 100% primary（`0` 与未配置等价，都不命中）。
- 多备机房（阈值最近语义）：`backupA:30,backupB:40` → A=30%、B=10%、primary=60%（A 阈值更小先吃满 [1,30]，B 吃 [31,40]）；方法级同理 `findOrder.backupA:50,findOrder.backupB:10`。**避免给两个机房配相同阈值。**
- 版本/分组非空时 serviceKey 形如 `com.foo.BarService:1.0.0:prod`，path 变为 `/dubbo/config/dubbo/com.foo.BarService:1.0.0:prod.cluster-traffic`。
- `DynamicConfigurationRoomWeightProvider` 收到变更事件后刷新对应 key 缓存，下一次调用即按新比例，无需重启。

**zkcli 操作示例**（对应上面 Spring Boot 配置：主机房 `c3`（preferred）、备机房 `ak`，配置中心在 c3 那台 ZK）：

```bash
# 连 c3 的 ZK（配置中心所在）
# 父节点不存在时先建：
create /dubbo/config/dubbo ""

# 接口级：30% 切 ak，70% 留 c3
create /dubbo/config/dubbo/com.javaoffers.dubbo.producer.TOrderService\$Iface::.cluster-traffic "ak:30"

# 方法级（同一节点多行）：
set /dubbo/config/dubbo/com.javaoffers.dubbo.producer.TOrderService\$Iface::.cluster-traffic "ak:30
findOrder.ak:50
createOrder.ak:0"

# 切回主机房：
set /dubbo/config/dubbo/com.javaoffers.dubbo.producer.TOrderService\$Iface::.cluster-traffic "ak:0"
```

> 注意：path 里的机房 id（`ak`）必须和 `registries:` 下的 key 一致；`$Iface` 在 shell 里用 `\$` 转义或单引号包路径。

> 路径映射依据：`TreePathDynamicConfiguration.buildPathKey(group, key)` = `rootPath + "/" + group + "/" + key`，默认 `rootPath = "/dubbo" + "/config" = "/dubbo/config"`（`configNamespace` 默认 `dubbo`，`configBasePath` 默认 `/config`，见 `TreePathDynamicConfiguration.java:55,160,172`）。

- 优点：改造集中在一个子包、不碰 Dubbo 核心；接口级 + 方法级两级粒度；热生效；默认行为（无配置）= 100% preferred，与原 `preferred` 硬短路一致；阈值匹配与备机房迭代顺序无关。
- 缺点：需要配置中心（Dubbo 已接入 Apollo/Nacos/ZK 任一即可）；阈值匹配是统计比例，小样本有波动；机房挂了会产错误（按设计，需调用方/上层处理）；多备机房不能配相同阈值。

#### 方案 B：用路由规则（Router）替代 registry weight

放弃在"注册中心级"切比例，改成在单注册中心内用 **condition router / tag router** 按 group/region 标签切比例。Router 由配置中心动态推送、热生效（`RegistryDirectory` 订阅 `dynamicConfiguration`）。

- 优点：Dubbo 官方推荐的动态流量治理路径，无需写代码。
- 缺点：要求主备机房 Provider 能被同一注册中心发现、或用 group 区分；多注册中心场景下不如方案 A 直接。

#### 方案 C：`override://` / 动态配置改 URL 参数

Dubbo 治理规则（`override` 协议、config center 的 `config` 协议）能动态改 URL 参数，但主要作用于 **RegistryDirectory 里的 provider URL**，而 `weight` 在这里挂在 registry-cluster 层的子 invoker 上，标准 override 路径够不到这一层。实测基本改不动 registry weight，不推荐。

#### 方案 D：重启 / 滚动重新 refer

把 weight 放配置中心，配合重启或 `ReferenceConfig.destroy()+init()` 重建引用。能生效但会断流量，不算"动态"。

### 5.3 方案对比

| 方案 | 能否热生效 | 改造量 | 适用场景 |
|------|-----------|--------|---------|
| 改 `RegistryConfig.weight` | ❌ refer 时固化 | 无 | 静态比例 |
| 自定义 `preferred-traffic` Cluster（方案 A，已实现） | ✅ | 小 | 多注册中心按接口动态主备切流 |
| Router 规则（condition/tag） | ✅ | 无（配置） | 单注册中心内按标签切流 |
| `override://` 改 registry weight | ❌ 作用层对不上 | — | 不推荐 |
| 重启 / 重新 refer | ❌ 断流 | 无 | 应急 |

## 6. 选路模式速查

| 需求 | 怎么配 |
|------|--------|
| 主备按比例切流 | 两个 registry 都设 `weight`，都**不**设 `preferred`，请求不带 force-zone |
| 纯主备（主挂才用备） | 主 registry 设 `preferred=true` |
| 强机房隔离 | 请求带 `registry_zone` + `force=true`，或实现 `ZoneDetector` |

## 7. 关键代码索引

| 关注点 | 位置 |
|--------|------|
| 选路主逻辑 | `dubbo-cluster/.../registry/ZoneAwareClusterInvoker.java:67` `doInvoke` |
| Cluster 工厂 | `dubbo-cluster/.../registry/ZoneAwareCluster.java` `doJoin` |
| zone 探测 SPI | `dubbo-rpc/.../ZoneDetector.java` |
| 多注册中心默认启用 zone-aware | `dubbo-config-api/.../ReferenceConfig.java:708` |
| registry weight 字段 | `dubbo-common/.../config/RegistryConfig.java:191` |
| registry URL 构建（weight 写入） | `dubbo-config-api/.../ConfigValidationUtils.java:217` `loadRegistries` |
| refresh 只跑一次守卫 | `dubbo-common/.../AbstractConfig.java:718` `refresh()` / `:736` `refreshed.set(true)` |
