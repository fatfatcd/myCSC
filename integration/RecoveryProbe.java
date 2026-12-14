import io.csc.sdk.Reader;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.time.Instant;

class RecoveryProbe {
    static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }
    public static void main(String[] args) throws Exception {
        String password = System.getenv("CSC_PASSWORD");
        Path dir = Path.of(args[2]);
        var events = new LinkedBlockingQueue<Reader.Event>();
        Instant stamp;
        try (var reader = new Reader(args[0], args[1], "public", "reader", password, 500);
             var sub = reader.subscribe("machine.virtual", events::add)) {
            var initial = sub.getInitialConfigs();
            check(initial.source() == Reader.Source.SERVER && initial.configs().size() == 2, "initial");
            Files.createFile(dir.resolve("online"));
            while (sub.status().state() != Reader.State.DEGRADED) Thread.sleep(50);
            stamp = sub.status().lastFullSyncTime();
            Files.createFile(dir.resolve("degraded"));
            var event = events.poll(25, TimeUnit.SECONDS);
            check(event != null && event.configId().equals("lost-java") && event.content().contains("443"), "native change");
            check(sub.status().state() == Reader.State.DEGRADED, "discovery still unavailable");
        }
        Files.createFile(dir.resolve("updated"));
        try (var reader = new Reader(args[0], args[1], "public", "reader", password, 500);
             var sub = reader.subscribe("machine.virtual", events::add)) {
            var initial = sub.getInitialConfigs();
            check(initial.source() == Reader.Source.CACHE && initial.state() == Reader.State.DEGRADED
                    && initial.lastFullSyncTime().equals(stamp) && initial.configs().size() == 2, "cache");
            check(initial.configs().stream().anyMatch(c -> c.configId().equals("lost-java") && c.content().contains("443")), "updated cache");
            Files.createFile(dir.resolve("cached"));
            var expected = new HashMap<>(Map.of("lost-python", "DELETE", "new", "443", "lost-java", "444"));
            while (!expected.isEmpty()) {
                var event = events.poll(25, TimeUnit.SECONDS);
                check(event != null && expected.containsKey(event.configId()), "unexpected recovery event");
                String value = expected.remove(event.configId());
                check(value.equals("DELETE") ? event.kind() == Reader.Kind.DELETE :
                        event.kind() == Reader.Kind.UPSERT && event.content().contains(value), "recovery content");
            }
            check(events.poll(1200, TimeUnit.MILLISECONDS) == null, "extra event");
            check(sub.status().state() == Reader.State.READY && sub.status().lastFullSyncTime().isAfter(stamp), "sync");
        }
    }
}
