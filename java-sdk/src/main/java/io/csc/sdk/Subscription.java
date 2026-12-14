package io.csc.sdk;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import static io.csc.sdk.Reader.*;
import static java.util.concurrent.TimeUnit.*;

/** One serial reconciliation queue per selector; waiters never acquire an I/O lock. */
final class Subscription implements Handle {
    final Reader reader;
    private final String selector;
    private final InitialWait initialWait=new InitialWait();
    private final ScheduledThreadPoolExecutor queue=new ScheduledThreadPoolExecutor(1,r->Reader.daemon(r,"csc-discovery"));
    private final Map<Member,Runnable> listeners=new ConcurrentHashMap<>();
    private final Map<Member,Value> current=new LinkedHashMap<>();
    private final Map<Member,Value> loading=new LinkedHashMap<>();
    private final Set<Member> dirty=ConcurrentHashMap.newKeySet();
    private final Set<Member> blocked=ConcurrentHashMap.newKeySet();
    private final Snapshots snapshots;
    private final Delivery delivery;
    private Set<Member> firstScope;
    private ScheduledFuture<?> refresh;
    private Instant syncTime;
    private volatile boolean closed,acquired,refused,scopeDenied;
    private boolean unavailable,diskFailure;
    private InitialConfigs first;
    private Problem error;
    private Status status;
    private Consumer<Status> onStatus;
    private Consumer<Problem> onError;

    Subscription(Reader reader,String selector,Consumer<Event> callback) {
        this.reader=reader; this.selector=selector;
        snapshots=new Snapshots(reader.http,reader.cache,selector);
        delivery=new Delivery(this,callback);
        status=new Status(selector,State.INITIALIZING,false,0,null,null);
        queue.setRemoveOnCancelPolicy(true);
    }
    void start() { initialWait.reserve(reader,SECONDS.toNanos(10)); enqueue(this::reconcile); }
    public synchronized InitialConfigs getInitialConfigs(Duration timeout) throws InterruptedException,TimeoutException {
        long budget=initialWait.budget(timeout);
        // A previous timeout leaves the subscription live. A later call can collect a
        // recovered batch immediately, but cannot restart the registration clock.
        boolean collectRecovered=initialWait.expiredOnce() && first!=null;
        if (!closed && first==null && initialWait.remaining(budget)>0) initialWait.reserve(reader,budget);
        while (true) {
            if (closed) throw new ClosedException();
            if (acquired) throw new IllegalStateException("Initial configs already acquired");
            if (status.state()==State.FAILED) throw new IllegalStateException("Initial subscription failed: "+error);
            if (first!=null && (initialWait.onTime(budget) || collectRecovered)) {
                acquired=true;
                status=new Status(selector,status.state(),true,status.memberCount(),status.lastFullSyncTime(),error);
                enqueue(()->{
                    for (Member m:List.copyOf(dirty)) if (dirty.remove(m) && listeners.containsKey(m)) readChange(m);
                    delivery.resume();
                });
                return first;
            }
            long left=initialWait.remaining(budget);
            if (left<=0) {
                initialWait.timeout();
                enqueue(()->report(ErrorType.TIMEOUT,Stage.INITIAL));
                throw new TimeoutException("Initial subscription timed out");
            }
            NANOSECONDS.timedWait(this,left);
        }
    }
    public synchronized Status status() { return status; }
    public synchronized Handle onError(Consumer<Problem> listener) { onError=Objects.requireNonNull(listener); return this; }
    public synchronized Handle onStatus(Consumer<Status> listener) { onStatus=Objects.requireNonNull(listener); return this; }
    private <T> void signal(Consumer<T> listener,T event) {
        if (listener!=null && !closed) reader.callbacks.execute(()->{ if (!closed) listener.accept(event); });
    }
    synchronized void report(ErrorType type,Stage stage) {
        var next=new Problem(type,stage);
        if (!next.equals(error) || status.state()==State.READY || stage==Stage.CALLBACK) signal(onError,next);
        error=next; health();
    }
    synchronized void health() {
        if (closed) return;
        State next=refused?State.FAILED:unavailable || diskFailure || delivery.degraded()?State.DEGRADED:
                syncTime==null?State.INITIALIZING:State.READY;
        State previous=status.state();
        status=new Status(selector,next,acquired,current.size(),syncTime,error);
        if (next!=previous) signal(onStatus,status);
        notifyAll();
    }
    boolean canDeliver(Member m) { return acquired && !closed && !scopeDenied && !blocked.contains(m); }
    void enqueue(Runnable task) { schedule(task,0); }
    ScheduledFuture<?> schedule(Runnable task,long millis) {
        if (closed) return null;
        try { return queue.schedule(()->{if (!closed) task.run();},millis,MILLISECONDS); }
        catch (RejectedExecutionException e) { if (!closed) throw e; return null; }
    }
    void connectionChanged(boolean connected) {
        enqueue(()->{
            if (listeners.isEmpty()) return;
            if (!connected) { unavailable=true; report(ErrorType.UNAVAILABLE,Stage.LISTEN); }
            later(connected?0:500);
        });
    }
    private void later(long delay) {
        if (refresh!=null) refresh.cancel(false);
        refresh=schedule(this::reconcile,delay);
    }
    private void listen(Member m) throws Exception {
        Runnable listener=listeners.computeIfAbsent(m,key->()->{
            if (dirty.add(key)) enqueue(()->{
                if (acquired && dirty.remove(key) && listeners.containsKey(key)) readChange(key);
            });
        });
        reader.listen(m,listener);
        if (closed) reader.detach(m,listener);
    }
    private void detach(Member m) {
        var listener=listeners.remove(m);
        if (listener!=null) reader.detach(m,listener);
    }
    private void reconcile() {
        Stage stage=Stage.DISCOVERY;
        Member reading=null;
        try {
            initialWait.remote(Thread.currentThread());
            Set<Member> found=new LinkedHashSet<>();
            if (firstScope!=null) found.addAll(firstScope);
            else {
                for (int n=1;!closed;n++) {
                    var page=reader.list(selector,n,100); found.addAll(page.items()); if (!page.hasMore()) break;
                }
                if (syncTime==null && !refused) firstScope=new LinkedHashSet<>(found);
            }
            var visible=new HashSet<>(found);
            found.addAll(current.keySet()); found.addAll(listeners.keySet()); found.addAll(blocked);
            Map<Member,Value> next=firstScope!=null?loading:new LinkedHashMap<>();
            for (var m:found) {
                if (closed) return;
                if (next.containsKey(m)) continue;
                if (blocked.contains(m) && !visible.contains(m)) continue;
                reading=m;
                try {
                    if (!visible.contains(m) || blocked.contains(m)) {
                        stage=Stage.READ;
                        if (reader.get(m.category(),m.dataId()).isEmpty()) { blocked.remove(m); deleted(m); continue; }
                    }
                    stage=Stage.LISTEN; listen(m);
                    stage=Stage.READ;
                    var value=reader.get(m.category(),m.dataId());
                    blocked.remove(m);
                    if (value.isPresent()) next.put(m,value.get()); else deleted(m);
                } catch (Transport.Refused denied) {
                    failure(denied,stage,m);
                }
            }
            initialWait.remote(null);
            if (closed) return;
            if (!blocked.isEmpty()) {
                // Keep the denied member's last known state, but never commit a partial round.
                if (acquired) {
                    current.putAll(next);
                    next.forEach(delivery::update);
                    health();
                }
                loading.clear();
                later(Math.min(reader.refreshMillis,1000));
                return;
            }
            firstScope=null; unavailable=refused=scopeDenied=false;
            install(next,Instant.now(),Source.SERVER);
            loading.clear();
            later(reader.refreshMillis);
        } catch (Exception e) {
            initialWait.remote(null); Thread.interrupted();
            if (!closed) failure(e,stage,reading);
        }
    }
    private void deleted(Member m) {
        detach(m); persist(()->snapshots.forget(m));
        if (current.remove(m)!=null) delivery.update(m,null);
    }
    private interface Disk { void run() throws java.io.IOException; }
    private void persist(Disk action) {
        try { action.run(); }
        catch (Exception e) { diskFailure=true; report(ErrorType.PERSISTENCE,Stage.SNAPSHOT); }
    }
    private void install(Map<Member,Value> values,Instant time,Source source) {
        syncTime=time;
        current.clear(); current.putAll(values);
        if (source==Source.SERVER) { diskFailure=false; persist(()->snapshots.save(current,time)); }
        if (first==null) delivery.baseline(current);
        current.forEach(delivery::update);
        synchronized(this) {
            health();
            if (first==null) {
                var configs=current.entrySet().stream().map(p->new Config(p.getKey().category(),p.getKey().dataId(),
                        p.getValue().content(),p.getValue().digest())).toList();
                first=new InitialConfigs(configs,source,time,status.state()); initialWait.complete();
            }
        }
        delivery.resume();
    }
    private void failure(Exception e,Stage stage,Member member) {
        if (e instanceof Transport.LoginFailure login && login.getCause() instanceof Exception cause) {
            failure(cause,Stage.LOGIN,null);
            return;
        }
        boolean denied=e instanceof Transport.Refused;
        if (denied || e instanceof Transport.Invalid || e instanceof IllegalArgumentException) {
            synchronized(this) {
                refused=true;
                if (!acquired) first=null;
            }
            firstScope=null; loading.clear();
            if (member!=null) { blocked.add(member); detach(member); }
            else { scopeDenied=true; List.copyOf(listeners.keySet()).forEach(this::detach); }
            if (denied) { reader.http.expire(); persist(()->snapshots.revoke(member)); }
            report(denied?ErrorType.DENIED:ErrorType.INVALID,stage);
        } else {
            unavailable=true; report(ErrorType.UNAVAILABLE,stage);
            if (first==null && !refused) {
                var loaded=snapshots.load(Instant.now());
                if (loaded!=null) { firstScope=null; loading.clear(); install(loaded.values(),loaded.time(),Source.CACHE); }
            }
        }
        later(Math.min(reader.refreshMillis,refused?1000:300));
    }
    void readChange(Member m) {
        if (closed || scopeDenied || blocked.contains(m)) return;
        try {
            var result=reader.get(m.category(),m.dataId());
            if (closed) return;
            if (result.isEmpty()) deleted(m);
            else {
                Value previous=current.put(m,result.get());
                if (!listeners.containsKey(m)) listen(m);
                if (!refused && !result.get().equals(previous)) persist(()->snapshots.save(current,syncTime));
            }
            delivery.update(m,current.get(m)); health();
        } catch (Exception e) { if (!closed) failure(e,Stage.READ,m); }
    }
    public void close() {
        synchronized(this) {
            if (closed) return;
            closed=true;
            initialWait.cancel();
            status=new Status(selector,State.CLOSED,acquired,status.memberCount(),status.lastFullSyncTime(),error);
            notifyAll();
        }
        queue.shutdownNow(); reader.subscriptions.remove(this);
        List.copyOf(listeners.keySet()).forEach(this::detach);
    }
}
