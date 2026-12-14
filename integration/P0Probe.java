import com.fasterxml.jackson.databind.ObjectMapper;
import io.csc.sdk.Manager;
import io.csc.sdk.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

/** Cross-SDK integration: observe a paused model upgrade, then its completion. */
class P0Probe {
    private static final String CATEGORY = "machine";
    private static final ObjectMapper JSON = new ObjectMapper();

    private static void check(boolean ok, String label) {
        if (!ok) throw new AssertionError(label);
    }

    public static void main(String[] args) throws Exception {
        String password = System.getenv("CSC_PASSWORD");
        try (var writer = new Manager(args[0], args[1], "public", "nacos", password, 1000)) {
            String payload = "x".repeat(2 * 1024 * 1024 - 1024);
            var fields = Map.of("note", Map.of("type", "text", "value", payload));
            check(writer.create("large", "java", fields) == Manager.Outcome.SUCCESS, "valid size");
            var first = writer.get("large", "java").orElseThrow();
            check(JSON.readTree(first.content()).at("/note/value").asText().equals(payload), "truncated value");
            var oversized = Map.of("note", Map.of("type", "text", "value", payload + "x".repeat(1024)));
            var outcome = writer.publish("large", "java", oversized, first.digest());
            check(outcome == Manager.Outcome.REJECTED, "oversize: " + outcome);
            check(first.equals(writer.get("large", "java").orElseThrow()), "oversize replaced original");
        }
        try (var writer = new Manager(args[2], args[1], "public", "nacos", password, 1000)) {
            var fields = Map.of("port", Map.of("type", "port", "value", "444"));
            check(writer.create("machine.virtual", "lost-java", fields) == Manager.Outcome.UNKNOWN, "lost response");
            var read = writer.get("machine.virtual", "lost-java").orElseThrow();
            check(JSON.readTree(read.content()).at("/port/value").asText().equals("444"), "read after UNKNOWN");
        }
        var events = new LinkedBlockingQueue<Reader.Event>();
        try (var client = new Reader(args[0], args[1], "public", "reader", password, 1000);
             var sub = client.subscribe(CATEGORY, events::add)) {
            var initial = sub.getInitialConfigs();
            check(initial.source() == Reader.Source.SERVER && initial.configs().size() == 15, "incomplete initial");
            var remaining = new HashSet<String>();
            for (int i = 0; i < 15; ++i) remaining.add("vm%02d".formatted(i));
            for (var item : initial.configs()) {
                check(remaining.remove(item.configId()) && item.category().equals(CATEGORY), "bad initial member");
                check(JSON.readTree(item.content()).has("zone") == (item.configId().compareTo("vm05") < 0), "schema");
            }
            check(events.isEmpty(), "unexpected initial callback");
            for (int i = 5; i < 15; ++i) remaining.add("vm%02d".formatted(i));
            Files.createFile(Path.of(args[3], "subscribed"));
            while (!remaining.isEmpty()) {
                var event = events.poll(30, TimeUnit.SECONDS);
                check(event != null && event.kind() == Reader.Kind.UPSERT && remaining.remove(event.configId()), "wrong delta");
                check(JSON.readTree(event.content()).at("/zone/value").asText().equals("443"), "zone missing");
            }
            check(events.poll(1500, TimeUnit.MILLISECONDS) == null, "extra callback");
        }
        System.out.println("PASS Java IT-11 and IT-31");
    }
}
