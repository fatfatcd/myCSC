package io.csc.sdk;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import static io.csc.sdk.Reader.*;

/** All slot mutations run on the subscription queue. Application code runs outside it. */
final class Delivery {
    private final Subscription sub;
    private final Consumer<Event> callback;
    private final Map<Member,Slot> slots=new HashMap<>();

    Delivery(Subscription sub,Consumer<Event> callback) { this.sub=sub; this.callback=callback; }
    void baseline(Map<Member,Value> values) {
        // A denial before acquisition invalidates the entire earlier baseline.
        slots.clear();
        values.forEach((m,v)->slots.computeIfAbsent(m,Slot::new).delivered=v.digest());
    }
    boolean degraded() { return slots.values().stream().anyMatch(s->s.failed || s.slow); }
    void update(Member m,Value value) { slots.computeIfAbsent(m,Slot::new).update(value); }
    void resume() { List.copyOf(slots.values()).forEach(Slot::dispatch); }
    private final class Slot {
        final Member member;
        Value latest;
        String delivered;
        boolean busy,failed,slow;
        int delay=1;
        ScheduledFuture<?> retry;
        Slot(Member member) { this.member=member; }
        String digest() { return latest==null?null:latest.digest(); }
        void update(Value value) {
            if (!Objects.equals(digest(),value==null?null:value.digest())) {
                if (retry!=null) retry.cancel(false);
                retry=null; delay=1;
            }
            latest=value;
            dispatch();
        }
        void dispatch() {
            if (busy || retry!=null || !sub.canDeliver(member)) return;
            if (Objects.equals(delivered,digest())) {
                failed=false;
                if (latest==null) slots.remove(member);
                return;
            }
            busy=true;
            var event=new Event(latest==null?Kind.DELETE:Kind.UPSERT,member.category(),member.dataId(),
                    latest==null?null:latest.content(),digest());
            sub.reader.callbacks.execute(()->{
                if (!sub.canDeliver(member)) { sub.enqueue(()->{busy=false; dispatch();}); return; }
                var alarm=sub.reader.timers.schedule(()->sub.enqueue(()->{
                    slow=true; sub.report(ErrorType.SLOW_CALLBACK,Stage.CALLBACK);
                }),60,TimeUnit.SECONDS);
                boolean ok=false;
                try { callback.accept(event); ok=true; }
                catch (RuntimeException ignored) { /* never expose business exceptions or config bodies */ }
                finally {
                    alarm.cancel(false);
                    boolean success=ok;
                    sub.enqueue(()->complete(event,success));
                }
            });
        }
        void complete(Event event,boolean success) {
            busy=slow=false;
            failed=!success;
            if (success) { delivered=event.digest(); delay=1; }
            else {
                sub.report(ErrorType.CALLBACK_FAILED,Stage.CALLBACK);
                if (Objects.equals(event.digest(),digest())) {
                    retry=sub.schedule(()->{
                        retry=null;
                        sub.readChange(member);
                    },delay*1000L);
                    delay=Math.min(60,delay*2);
                }
            }
            dispatch(); sub.health();
        }
    }
}
