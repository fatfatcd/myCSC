package io.csc.starter;

import io.csc.sdk.Reader;
import java.util.*;
import java.util.function.Consumer;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.boot.context.properties.*;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@ConditionalOnProperty(prefix="csc",name="enabled",havingValue="true")
@EnableConfigurationProperties(CscAutoConfiguration.Settings.class)
public class CscAutoConfiguration {
    @ConfigurationProperties("csc")
    public record Settings(String nacos,String adapter,String tenant,String username,String password,
                           Long refreshMillis,List<Binding> subscriptions) {
        @Override public String toString() { return "CSC settings [redacted]"; }
    }
    public record Binding(String selector,String callback) {}
    public interface Callback extends Consumer<Reader.Event> {}

    @Bean(destroyMethod="close") @ConditionalOnMissingBean(Reader.class)
    Reader cscReader(Settings s) throws Exception {
        return new Reader(s.nacos(),s.adapter(),s.tenant(),s.username(),s.password(),s.refreshMillis()==null?5000:s.refreshMillis());
    }
    @Bean(destroyMethod="close")
    AutoCloseable cscSubscriptions(Settings s,Reader reader,BeanFactory beans) {
        List<Reader.Handle> handles=new ArrayList<>();
        try {
            if (s.subscriptions()!=null) for (Binding b:s.subscriptions())
                handles.add(reader.subscribe(b.selector(),beans.getBean(b.callback(),Callback.class)));
        } catch (RuntimeException e) { handles.forEach(Reader.Handle::close); throw e; }
        return () -> handles.forEach(Reader.Handle::close);
    }
}
