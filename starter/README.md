Install `java-sdk` first (`mvn -f java-sdk/pom.xml install`), then install `starter` and depend on `io.csc:starter:0.1.0`. Provide a Spring bean of type `CscAutoConfiguration.Callback` named `onMachine` and configure `application.yml`:

```yaml
csc:
  enabled: true
  nacos: ${CSC_NACOS_URL}
  adapter: ${CSC_ADAPTER_URL}
  username: ${CSC_USER}
  password: ${CSC_PASSWORD}
  tenant: demo
  refresh-millis: 5000
  cache:
    enabled: true
    directory: ${user.home}/.csc/snapshots
    allow-offline-startup: true
    max-age: 24h # optional; omit for unlimited age
  subscriptions:
    - selector: machine.virtual
      callback: onMachine
```

The Nacos URL includes its context (e.g. `http://localhost:8848/nacos`). The adapter URL is its base URL. Supply trusted endpoints and protect HTTP and native client traffic in deployment. The starter owns the handles; shutting down the context removes its subscriptions. An application-provided `Reader` or `Manager` bean replaces the default reader.

Inject `CscAutoConfiguration.Subscriptions` to obtain handles in YAML order. Each starts its own loading budget when registered. Choose the handles to await; no initial values are sent to the callback. For example, in an `ApplicationRunner`:

```java
var handle = subscriptions.handles().get(0);
handle.onError(problem -> log.warn("CSC {} at {}", problem.type(), problem.stage()));
handle.onStatus(status -> log.info("CSC {}: {}", status.selector(), status.state()));
var first = handle.getInitialConfigs(Duration.ofSeconds(10));
// first.configs() may be empty. Inspect source(), state() and lastFullSyncTime().
```

The first result can be acquired once. `getInitialConfigs()` defaults to ten seconds; a timeout does not unsubscribe. The callback receives subsequent `UPSERT` and `DELETE` differences. It may run concurrently for different instances and should tolerate retries. Use `handle.status()` for the current state and most recent error. Direct Java callers use `reader.subscribe(selector, callback)` and close the handle and reader themselves.

The cache stores raw configuration in a private POSIX directory. Use an application-specific volume. `csc.environment` and `csc.application` default to the active Spring profiles and `spring.application.name` (falling back to SDK defaults). Scope also includes both endpoints, tenant and username. Set `allow-offline-startup: false` when online authorization is required on every start.

For management use `Manager.create(category, id, fields)` or `publish(category, id, fields, Manager.NOT_EXISTS)` to create, and pass the previous `get()` digest to `publish` to modify. Check the returned `Manager.Outcome`: `SUCCESS`, `REJECTED`, `CONFLICT` or `UNKNOWN`. Read back the original ID before deciding what to do after an unknown outcome. Missing conditions are rejected locally.

### Scoped listeners on Nacos 3.3.1

The stock Java client's batch listen builder fills the inner contexts but does not identify the corresponding group and data ID on the outer request used for authorization. This can leave a group reader without change notifications even though discovery and individual reads succeed. `ScopedWatch` uses the Nacos client's native gRPC transport with one resource per listen/unlisten request. The envelope and its single context identify the same tenant, group and data ID; the credential belongs to the caller. No additional permission or server patch is required.

One reader shares its connection across subscriptions. A native change notification triggers an authorized read, not delivery of notification payload data. On reconnect the reader registers its active resources again and reconciles their current values. Periodic discovery handles new members; it is not the notification path for known members. Events represent current state, not a replay of every intermediate write.

From the repository root, with JDK 17, Maven, Docker, adapter Python requirements and the built model-plugin jar available:

```sh
mvn -f java-sdk/pom.xml install
mvn -f starter/pom.xml clean package dependency:copy-dependencies
python3 -B -m integration.java_sdk_it
```

The isolated single-node Nacos 3.3.1 + PostgreSQL 16 fixture grants the YAML reader only `r` on `public:machine:config/*`. Its known-member test sets a 300-second discovery interval and allows only 15 seconds per event. It verifies updates, an actual server restart, another update after reconnect, and deletion on the same subscription. New-member discovery and unsubscribe are tested separately at a shorter interval. Cluster failover, TLS, token expiry during a live watch and other Nacos versions are not covered by this fixture.

Nacos 3.3.1's native `com.alibaba.nacos.common.remote.client` logger can include credential headers on RPC errors. Disable that logger in the native and application logging configuration, or use tested credential redaction, before enabling production logging.
