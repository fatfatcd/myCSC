package io.csc.starter;

import io.csc.sdk.Reader;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import static org.junit.jupiter.api.Assertions.*;

class StarterTest {
    @Test void registeredHandlesAreDistinctAndClosedWithContext() {
        Reader.Handle first,second;
        try (var ctx=new AnnotationConfigApplicationContext()) {
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test",Map.ofEntries(
                    Map.entry("csc.enabled",true), Map.entry("csc.nacos","http://127.0.0.1:1"),
                    Map.entry("csc.adapter","http://127.0.0.1:1"), Map.entry("csc.tenant","tenant"),
                    Map.entry("csc.username","test"), Map.entry("csc.password","test"),
                    Map.entry("csc.cache.enabled",false), Map.entry("csc.cache.max-age","24h"),
                    Map.entry("csc.subscriptions[0].selector","machine*"),Map.entry("csc.subscriptions[0].callback","capture"),
                    Map.entry("csc.subscriptions[1].selector","machine.vm"),Map.entry("csc.subscriptions[1].callback","capture"))));
            ctx.registerBean("capture",CscAutoConfiguration.Callback.class,()->event->{});
            ctx.register(CscAutoConfiguration.class); ctx.refresh();
            var cache=ctx.getBean(CscAutoConfiguration.Settings.class).cache();
            assertFalse(cache.enabled()); assertEquals(Duration.ofHours(24),cache.maxAge());
            var subscriptions=ctx.getBean(CscAutoConfiguration.Subscriptions.class);
            first=subscriptions.handles().get(0); second=subscriptions.handles().get(1);
            assertEquals("machine*",first.status().selector()); assertEquals("machine.vm",second.status().selector());
        }
        assertEquals(Reader.State.CLOSED,first.status().state());
        assertEquals(Reader.State.CLOSED,second.status().state());
    }
}
