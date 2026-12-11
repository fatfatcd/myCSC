package io.csc.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

public class Reader implements AutoCloseable {
    public record Member(String category,String group,String dataId) {}
    public record Page(List<Member> items,int page,int pageSize,boolean hasMore) {}
    public record Value(String content,String digest) {}
    public enum Kind { UPSERT, DELETE }
    public record Event(Kind kind,String category,String configId,String content,String digest) {}
    public interface Handle extends AutoCloseable { void close(); }
    final Transport http;
    private final ScopedWatch config;
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t=new Thread(r,"csc-discovery"); t.setDaemon(true); return t;
    });
    private final Set<Subscription> subscriptions = ConcurrentHashMap.newKeySet();
    private final long refreshMillis;
    private volatile boolean closed;

    public Reader(String nacos,String adapter,String tenant,String username,String password,long refreshMillis) throws Exception {
        if (refreshMillis<1) throw new IllegalArgumentException("Invalid refresh period");
        this.refreshMillis=refreshMillis;
        http=new Transport(nacos,adapter,tenant,username,password);
        config=new ScopedWatch(http,worker);
    }
    static String group(String category) { return Transport.required(category).split("\\.",-1)[0]; }
    static boolean matches(String selector,String category) {
        return selector.endsWith("*") ? category.startsWith(selector.substring(0,selector.length()-1)) : category.equals(selector);
    }
    public Optional<Value> get(String category,String id) throws Exception {
        var j=http.call("GET",http.config(),http.params(category,id),null);
        if (j==null) return Optional.empty();
        String content=Transport.required(j.path("content").textValue());
        var obj=Transport.JSON.readTree(content);
        if (!category.equals(obj.path("category").textValue()) || !id.equals(obj.path("configId").textValue()))
            throw new IllegalStateException("Instance identity mismatch");
        return Optional.of(new Value(content,Transport.required(j.path("md5").textValue())));
    }
    public Page list(String selector) throws Exception { return list(selector,1,50); }
    public Page list(String selector,int page,int size) throws Exception {
        var j=http.call("GET",http.adapter+"/instances",Map.of("tenant",http.tenant,"selector",Transport.required(selector),
                "page",Integer.toString(page),"pageSize",Integer.toString(size)),null);
        if (!j.path("items").isArray() || !j.path("hasMore").isBoolean() || j.path("page").asInt()!=page || j.path("pageSize").asInt()!=size)
            throw new IllegalStateException("Invalid membership page");
        List<Member> items=new ArrayList<>();
        for (JsonNode i:j.get("items")) {
            String cat=Transport.required(i.path("category").textValue());
            if (!matches(selector,cat) || !group(cat).equals(i.path("group").textValue())) throw new IllegalStateException("Unexpected member");
            items.add(new Member(cat,group(cat),Transport.required(i.path("dataId").textValue())));
        }
        return new Page(List.copyOf(items),page,size,j.get("hasMore").booleanValue());
    }
    public synchronized Handle subscribe(String selector,Consumer<Event> callback) {
        if (closed) throw new IllegalStateException("Client closed");
        var sub=new Subscription(Transport.required(selector),Objects.requireNonNull(callback));
        subscriptions.add(sub);
        sub.task=worker.scheduleWithFixedDelay(sub::refresh,0,refreshMillis,TimeUnit.MILLISECONDS);
        return sub;
    }
    public void unsubscribe(Handle handle) { handle.close(); }
    static void failed(Exception e) {
        System.getLogger("io.csc.sdk").log(System.Logger.Level.WARNING,"Subscription operation failed: "+e.getClass().getSimpleName());
    }
    private final class Subscription implements Handle {
        final String selector; final Consumer<Event> callback;
        final Map<Member,Runnable> listeners=new HashMap<>();
        final Map<Member,String> delivered=new HashMap<>();
        volatile ScheduledFuture<?> task; boolean stopped;
        Subscription(String selector,Consumer<Event> callback) { this.selector=selector; this.callback=callback; }
        synchronized void refresh() {
            if (stopped) return;
            try {
                Set<Member> found=new LinkedHashSet<>();
                for (int n=1;;n++) { var p=list(selector,n,100); found.addAll(p.items()); if (!p.hasMore()) break; }
                found.addAll(listeners.keySet());
                for (var m:found) {
                    if (stopped) return;
                    try {
                        Runnable listener=listeners.getOrDefault(m,() -> sync(m));
                        config.add(m,listener);
                        listeners.put(m,listener);
                        sync(m);
                    } catch (Exception e) { failed(e); }
                }
            } catch (Exception e) { failed(e); }
        }
        synchronized void sync(Member m) {
            if (stopped || !listeners.containsKey(m)) return;
            try {
                var current=get(m.category(),m.dataId());
                if (current.isEmpty()) {
                    if (delivered.containsKey(m)) callback.accept(new Event(Kind.DELETE,m.category(),m.dataId(),null,null));
                    delivered.remove(m); detach(m);
                } else {
                    var v=current.get();
                    if (!v.digest().equals(delivered.get(m))) {
                        callback.accept(new Event(Kind.UPSERT,m.category(),m.dataId(),v.content(),v.digest()));
                        delivered.put(m,v.digest());
                    }
                }
            } catch (Exception e) { failed(e); }
        }
        void detach(Member m) {
            var l=listeners.remove(m);
            if (l!=null) config.remove(m,l);
        }
        public synchronized void close() {
            stopped=true; if(task!=null) task.cancel(false);
            List.copyOf(listeners.keySet()).forEach(this::detach); delivered.clear(); subscriptions.remove(this);
        }
    }
    public void close() throws Exception {
        synchronized(this) { if (closed) return; closed=true; }
        List.copyOf(subscriptions).forEach(Subscription::close);
        try { config.close(); } finally { worker.shutdownNow(); }
    }
}
