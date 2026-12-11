import io.csc.sdk.*;
import io.csc.starter.CscAutoConfiguration.Callback;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.*;

@Configuration(proxyBeanMethods=false) @EnableAutoConfiguration
public class Probe {
    static final BlockingQueue<Reader.Event> events=new LinkedBlockingQueue<>();
    @Bean Callback capture(){return events::add;}
    static int checks;
    static void ok(boolean condition,String label){if(!condition)throw new AssertionError(label); System.out.println("PASS "+(++checks)+": "+label);}
    interface Action {void run() throws Exception;}
    static void denied(Action op,String label)throws Exception{try{op.run();}catch(IllegalStateException expected){ok(true,label);return;}throw new AssertionError(label);}
    static Map<String,?> fields(String v){return Map.of("port",Map.of("type","port","value",v));}
    static Manager client(String user,String tenant,String pass,long period)throws Exception{
        return new Manager(System.getenv("CSC_NACOS_URL"),System.getenv("CSC_ADAPTER_URL"),tenant,user,pass,period);
    }
    static Reader.Event next(BlockingQueue<Reader.Event> q,String id,Reader.Kind k)throws Exception{
        var e=q.poll(15,TimeUnit.SECONDS);ok(e!=null && id.equals(e.configId()) && e.kind()==k,k+" "+id);return e;
    }
    public static void main(String[] args)throws Exception {
        try {run();}catch(Throwable t){t.printStackTrace();System.exit(1);}System.exit(0);
    }
    static void run()throws Exception{
        String pw=System.getenv("CSC_PASSWORD"), cat="machine.virtual";
        denied(()->client("reader","public","invalid",500),"invalid login rejected");
        try(var a=client("nacos","public",pw,500);var r=client("reader","public",pw,500);var other=client("reader","second",pw,500)){
            a.publish("machine","parent",fields("443"));a.publish(cat,"vm",fields("443"));
            ok(r.list(cat).items().size()==1,"same-group exact selection");
            ok(r.list("machine*",1,1).hasMore(),"prefix pagination");
            ok(other.list("machine*").items().isEmpty(),"caller-scoped discovery");
            denied(()->other.get(cat,"vm"),"cross tenant read denied");
            denied(()->r.remove(cat,"vm"),"reader delete denied");
            denied(()->r.publish(cat,"vm",fields("444")),"reader publish denied");
            denied(()->a.remove("machine","vm"),"wrong category delete refused");
            String digest=r.get(cat,"vm").orElseThrow().digest();
            denied(()->a.publish(cat,"vm",fields("70000")),"plugin false rejected");
            ok(r.get(cat,"vm").orElseThrow().digest().equals(digest),"rejection preserved value");
            SpringApplication app=new SpringApplication(Probe.class);app.setWebApplicationType(WebApplicationType.NONE);
            try(var ctx=app.run("--spring.config.location=file:integration/java_sdk_probe/application.yml")){
                next(events,"vm",Reader.Kind.UPSERT);a.publish(cat,"vm",fields("444"),digest);
                ok(r.get(cat,"vm").orElseThrow().content().contains("444"),"CAS write persisted");
                ok(next(events,"vm",Reader.Kind.UPSERT).content().contains("444"),"native update before discovery interval");
                denied(()->a.publish(cat,"vm",fields("443"),digest),"stale CAS refused");
                var dir=java.nio.file.Path.of(System.getenv("CSC_IT_DIR"));
                java.nio.file.Files.createFile(dir.resolve("ready"));
                while(!java.nio.file.Files.exists(dir.resolve("restarted"))) Thread.sleep(200);
                ok(events.isEmpty(),"outage produced no false delete or duplicate");
                a.publish(cat,"vm",fields("443"));
                ok(next(events,"vm",Reader.Kind.UPSERT).content().contains("443"),"post-restart reconciliation");
                a.publish(cat,"vm",fields("444"));
                ok(next(events,"vm",Reader.Kind.UPSERT).content().contains("444"),"post-reconnect native update");
                a.remove(cat,"vm");ok(next(events,"vm",Reader.Kind.DELETE).content()==null,"delete has no content");
            }
            a.remove(cat,"vm");ok(a.get(cat,"vm").isEmpty(),"idempotent delete");
            BlockingQueue<Reader.Event> q=new LinkedBlockingQueue<>();var h=r.subscribe(cat,q::add);
            Thread.sleep(1000);a.publish(cat,"new",fields("443"));next(q,"new",Reader.Kind.UPSERT);
            a.publish(cat,"recovered",fields("444"));next(q,"recovered",Reader.Kind.UPSERT);
            a.remove(cat,"new");next(q,"new",Reader.Kind.DELETE);
            r.unsubscribe(h);a.publish(cat,"new",fields("444"));ok(q.poll(2,TimeUnit.SECONDS)==null,"unsubscribe stops delivery");
            ok(events.isEmpty(),"closed context stopped delivery");
        }
    }
}
