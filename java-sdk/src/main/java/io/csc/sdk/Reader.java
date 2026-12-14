package io.csc.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

public class Reader implements AutoCloseable {
    public record Member(String category,String group,String dataId) {}
    public record Page(List<Member> items,int page,int pageSize,boolean hasMore) {}
    public record Value(String content,String digest) {}
    public enum Kind { UPSERT, DELETE }
    public enum State { INITIALIZING, READY, DEGRADED, FAILED, CLOSED }
    public enum Source { SERVER, CACHE }
    public enum Stage { LOGIN, DISCOVERY, LISTEN, READ, CALLBACK, SNAPSHOT, INITIAL }
    public enum ErrorType { UNAVAILABLE, DENIED, INVALID, CALLBACK_FAILED, SLOW_CALLBACK, PERSISTENCE, TIMEOUT }
    public record Problem(ErrorType type,Stage stage) {}
    public record Status(String selector,State state,boolean initialComplete,int memberCount,Instant lastFullSyncTime,Problem lastError) {}
    public record Config(String category,String configId,String content,String digest) {}
    public record InitialConfigs(List<Config> configs,Source source,Instant lastFullSyncTime,State state) {}
    public record Event(Kind kind,String category,String configId,String content,String digest) {}
    public static final class ClosedException extends IllegalStateException {
        ClosedException() { super("Subscription closed"); }
    }
    public interface Handle extends AutoCloseable {
        InitialConfigs getInitialConfigs(Duration timeout) throws InterruptedException, TimeoutException;
        default InitialConfigs getInitialConfigs() throws InterruptedException, TimeoutException {
            return getInitialConfigs(Duration.ofSeconds(10));
        }
        default InitialConfigs getInitialConfigs(long timeoutMillis) throws InterruptedException, TimeoutException {
            return getInitialConfigs(Duration.ofMillis(timeoutMillis));
        }
        Status status();
        Handle onError(Consumer<Problem> listener);
        Handle onStatus(Consumer<Status> listener);
        void close();
    }
    public record Cache(boolean enabled,Path directory,boolean allowOfflineStartup,Duration maxAge,
                        String environment,String application) {
        public Cache(boolean enabled,Path directory,boolean allowOfflineStartup,Duration maxAge) {
            this(enabled,directory,allowOfflineStartup,maxAge,System.getProperty("csc.environment","default"),
                    System.getProperty("csc.application",System.getProperty("user.dir")));
        }
        public Cache {
            if (directory==null) directory=Path.of(System.getProperty("user.home"),".csc","snapshots");
            if (maxAge!=null && (maxAge.isNegative() || maxAge.isZero())) throw new IllegalArgumentException("Invalid max age");
            Transport.required(environment); Transport.required(application);
        }
        public static Cache defaults() { return new Cache(true,null,true,null); }
    }

    final Transport http;
    final Cache cache;
    final long refreshMillis;
    private ScopedWatch config;
    final ScheduledThreadPoolExecutor timers=new ScheduledThreadPoolExecutor(2,r->daemon(r,"csc-timer"));
    final ExecutorService callbacks=Executors.newCachedThreadPool(r->daemon(r,"csc-callback"));
    final Set<Subscription> subscriptions=ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    static Thread daemon(Runnable r,String name) {
        Thread t=new Thread(r,name); t.setDaemon(true); return t;
    }
    public Reader(String nacos,String adapter,String tenant,String username,String password,long refreshMillis) throws Exception {
        this(nacos,adapter,tenant,username,password,refreshMillis,Cache.defaults());
    }
    public Reader(String nacos,String adapter,String tenant,String username,String password,long refreshMillis,Cache cache) throws Exception {
        if (refreshMillis<1) throw new IllegalArgumentException("Invalid refresh period");
        this.refreshMillis=refreshMillis;
        this.cache=Objects.requireNonNull(cache);
        http=new Transport(nacos,adapter,tenant,username,password);
        timers.setRemoveOnCancelPolicy(true);
    }
    static String group(String category) { return Transport.required(category).split("\\.",-1)[0]; }
    static boolean matches(String selector,String category) {
        return selector.endsWith("*") ? category.startsWith(selector.substring(0,selector.length()-1)) : category.equals(selector);
    }
    private static String validate(String selector) {
        String prefix=Transport.required(selector).replaceFirst("\\*$","");
        if (prefix.isBlank() || prefix.contains("*")) throw new IllegalArgumentException("Invalid selector");
        return selector;
    }
    static Value verified(String category,String id,String content,String digest) {
        if (content==null || !Transport.md5(content).equalsIgnoreCase(digest)) throw new Transport.Invalid();
        var obj=Transport.parse(content);
        if (!category.equals(obj.path("category").textValue()) || !id.equals(obj.path("configId").textValue()))
            throw new Transport.Invalid();
        return new Value(content,digest.toLowerCase(Locale.ROOT));
    }
    public Optional<Value> get(String category,String id) throws Exception {
        var j=http.read(http.config(),http.params(category,id));
        if (j==null) return Optional.empty();
        return Optional.of(verified(category,id,j.path("content").textValue(),j.path("md5").textValue()));
    }
    public Page list(String selector) throws Exception { return list(selector,1,50); }
    public Page list(String selector,int page,int size) throws Exception {
        var j=http.read(http.adapter+"/instances",Map.of("tenant",http.tenant,"selector",validate(selector),
                "page",Integer.toString(page),"pageSize",Integer.toString(size)));
        if (!j.path("items").isArray() || !j.path("hasMore").isBoolean() || j.path("page").asInt()!=page || j.path("pageSize").asInt()!=size)
            throw new Transport.Invalid();
        List<Member> items=new ArrayList<>();
        for (JsonNode i:j.get("items")) {
            String cat=Transport.required(i.path("category").textValue());
            if (!matches(selector,cat) || !group(cat).equals(i.path("group").textValue())) throw new Transport.Invalid();
            items.add(new Member(cat,group(cat),Transport.required(i.path("dataId").textValue())));
        }
        return new Page(List.copyOf(items),page,size,j.get("hasMore").booleanValue());
    }
    public synchronized Handle subscribe(String selector,Consumer<Event> callback) {
        if (closed) throw new IllegalStateException("Client closed");
        var sub=new Subscription(this,validate(selector),Objects.requireNonNull(callback));
        subscriptions.add(sub);
        sub.start();
        return sub;
    }
    public void unsubscribe(Handle handle) { handle.close(); }
    private synchronized ScopedWatch watch() {
        if (closed) throw new ClosedException();
        if (config==null) config=new ScopedWatch(http,timers,connected->{
            http.expire();
            subscriptions.forEach(s->s.connectionChanged(connected));
        });
        return config;
    }
    void listen(Member m,Runnable listener) throws Exception { watch().add(m,listener); }
    void detach(Member m,Runnable listener) { if (config!=null) config.remove(m,listener); }
    public void close() throws Exception {
        synchronized(this) { if (closed) return; closed=true; }
        List.copyOf(subscriptions).forEach(Subscription::close);
        try { if (config!=null) config.close(); }
        finally { timers.shutdownNow(); callbacks.shutdown(); }
    }
}
