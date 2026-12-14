package io.csc.sdk;

import java.time.Duration;
import java.util.concurrent.ScheduledFuture;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/** Startup budget belongs to the subscription, not to each waiting call. */
final class InitialWait {
    private final long started=System.nanoTime();
    private ScheduledFuture<?> reserve;
    private volatile Thread remote;
    private long finished;
    private boolean timedOut;

    long remaining(long budget) { return budget-(System.nanoTime()-started); }
    long budget(Duration timeout) {
        if (timeout.isZero() || timeout.isNegative()) throw new IllegalArgumentException("Invalid timeout");
        return timeout.toNanos();
    }
    boolean expiredOnce() { return timedOut; }
    void timeout() { timedOut=true; }
    boolean onTime(long budget) { return finished-started<=budget; }
    void remote(Thread thread) { remote=thread; }
    void complete() { finished=System.nanoTime(); cancel(); }
    synchronized void cancel() {
        if (reserve!=null) reserve.cancel(false);
        reserve=null;
    }
    synchronized void reserve(Reader reader,long budget) {
        if (!reader.cache.enabled() || !reader.cache.allowOfflineStartup()) return;
        cancel();
        reserve=reader.timers.schedule(()->{
            synchronized(this) {
                Thread active=remote;
                if (reserve!=null && active!=null) active.interrupt();
            }
        },Math.max(0,remaining(budget-budget/5)),NANOSECONDS);
    }
}
