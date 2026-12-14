package io.csc.sdk;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.io.TempDir;
import static io.csc.sdk.Reader.*;

abstract class SubscriptionFixture {
    @TempDir Path dir;
    final Map<String,String> remote = new ConcurrentSkipListMap<>();
    final Map<String,Runnable> notifications = new ConcurrentHashMap<>();
    final BlockingQueue<Event> events = new LinkedBlockingQueue<>();
    volatile boolean offline, denied, filtered, revoked;
    volatile String broken;
    final CountDownLatch partial = new CountDownLatch(1);

    Reader reader(long refresh) throws Exception {
        return new Reader("http://localhost:8848","http://localhost:8080","demo","test","test",refresh,
                new Cache(true,dir,true,null)) {
            @Override public Page list(String selector,int page,int size) throws Exception {
                if (offline) throw new IOException();
                if (denied) throw new Transport.Refused(403);
                if (filtered) return new Page(List.of(),page,size,false);
                return new Page(remote.keySet().stream().filter(id->!revoked || !id.equals("a"))
                        .map(id->new Member("machine.vm","machine",id)).toList(),page,size,false);
            }
            @Override public Optional<Value> get(String category,String id) throws Exception {
                if (revoked && id.equals("a")) throw new Transport.Refused(403);
                if (id.equals(broken)) { partial.countDown(); throw new IOException(); }
                String v = remote.get(id);
                if (v==null) return Optional.empty();
                String raw = "{\"category\":\"machine.vm\",\"configId\":\""+id+"\",\"v\":"+v+"}";
                return Optional.of(new Value(raw,Transport.md5(raw)));
            }
            @Override void listen(Member m,Runnable listener) { notifications.put(m.dataId(),listener); }
            @Override void detach(Member m,Runnable listener) { notifications.remove(m.dataId(),listener); }
        };
    }
}
