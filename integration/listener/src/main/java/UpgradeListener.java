import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.config.listener.Listener;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Properties;
import java.util.concurrent.*;

public final class UpgradeListener {
    public static void main(String[] args) throws Exception {
        var props = new Properties();
        props.setProperty("serverAddr", System.getenv("CSC_SERVER"));
        props.setProperty("username", "nacos");
        props.setProperty("password", System.getenv("CSC_PASSWORD"));
        var client = NacosFactory.createConfigService(props);
        var events = new LinkedBlockingQueue<String>();
        var json = new ObjectMapper();
        Listener listener = new Listener() {
            public Executor getExecutor() { return null; }
            public void receiveConfigInfo(String content) { events.add(content == null ? "null" : content); }
        };
        try {
            String initial = client.getConfigAndSignListener("vm", "machine", 5000, listener);
            if (!"east".equals(json.readTree(initial).path("name").path("value").asText()))
                throw new AssertionError("unexpected initial content");
            System.out.println("CSC_LISTENING");
            boolean ready = false, upgraded = false;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (System.nanoTime() < deadline) {
                String content = events.poll(200, TimeUnit.MILLISECONDS);
                if (content == null) continue;
                JsonNode body = json.readTree(content);
                String name = body.path("name").path("value").asText();
                if (!name.equals("east") && !name.equals("ready")) throw new AssertionError("unexpected listener value");
                if (name.equals("ready") && !ready) { ready = true; System.out.println("CSC_READY"); }
                if (body.has("zone")) {
                    if (!ready || !name.equals("ready") || !body.path("zone").path("value").asText().equals("east"))
                        throw new AssertionError("unexpected upgraded document");
                    if (!upgraded) deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    upgraded = true;
                }
            }
            if (!upgraded) throw new AssertionError("missing upgrade callback");
            System.out.println("CSC_UPGRADED");
        } finally {
            client.removeListener("vm", "machine", listener);
            client.shutDown();
        }
    }
}
