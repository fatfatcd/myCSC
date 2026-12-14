package io.csc.starter;

import io.csc.sdk.Reader;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.function.Consumer;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.boot.context.properties.*;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

@AutoConfiguration
@ConditionalOnProperty(prefix="csc",name="enabled",havingValue="true")
@EnableConfigurationProperties(CscAutoConfiguration.Settings.class)
public class CscAutoConfiguration {
    @ConfigurationProperties("csc")
    public record Settings(String nacos,String adapter,String tenant,String username,String password,
                           Long refreshMillis,List<Binding> subscriptions,Cache cache) {
        @Override public String toString() { return "CSC settings [redacted]"; }
    }
    public record Binding(String selector,String callback) {}
    public record Cache(Boolean enabled,Path directory,Boolean allowOfflineStartup,Duration maxAge) {}
    public record Subscriptions(List<Reader.Handle> handles) implements AutoCloseable {
        public Subscriptions { handles=List.copyOf(handles); }
        public void close() { handles.forEach(Reader.Handle::close); }
    }
    public interface Callback extends Consumer<Reader.Event> {}

    @Bean(destroyMethod="close") @ConditionalOnMissingBean(Reader.class)
    Reader cscReader(Settings s,Environment env) throws Exception {
        Cache c=s.cache()==null?new Cache(null,null,null,null):s.cache();
        var defaults=Reader.Cache.defaults();
        String profiles=String.join(",",env.getActiveProfiles());
        var cache=new Reader.Cache(!Boolean.FALSE.equals(c.enabled()),c.directory(),!Boolean.FALSE.equals(c.allowOfflineStartup()),
                c.maxAge(),env.getProperty("csc.environment",profiles.isBlank()?defaults.environment():profiles),
                env.getProperty("csc.application",env.getProperty("spring.application.name",defaults.application())));
        return new Reader(s.nacos(),s.adapter(),s.tenant(),s.username(),s.password(),s.refreshMillis()==null?5000:s.refreshMillis(),cache);
    }
    @Bean(destroyMethod="close")
    Subscriptions cscSubscriptions(Settings s,Reader reader,BeanFactory beans) {
        List<Reader.Handle> handles=new ArrayList<>();
        try {
            if (s.subscriptions()!=null) for (Binding b:s.subscriptions())
                handles.add(reader.subscribe(b.selector(),beans.getBean(b.callback(),Callback.class)));
        } catch (RuntimeException e) { handles.forEach(Reader.Handle::close); throw e; }
        return new Subscriptions(handles);
    }
}
