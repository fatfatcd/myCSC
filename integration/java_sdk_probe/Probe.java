import io.csc.sdk.*;
import io.csc.starter.CscAutoConfiguration.Callback;
import io.csc.starter.CscAutoConfiguration.Subscriptions;
import static io.csc.sdk.Manager.Outcome.*;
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
        try {if(args.length==0) run(); else offline();}catch(Throwable t){t.printStackTrace();System.exit(1);}System.exit(0);
    }
    static void offline()throws Exception{
        try(var r=client("reader","public",System.getenv("CSC_PASSWORD"),500);var h=r.subscribe("machine.virtual",events::add)){
            var initial=h.getInitialConfigs(4000);
            ok(initial.source()==Reader.Source.CACHE && initial.state()==Reader.State.DEGRADED && initial.configs().size()==1
                    && initial.configs().get(0).content().contains("444") && initial.lastFullSyncTime()!=null,"separate JVM offline recovery");
        }
    }
    static void race(Manager a,String pw,String cat,String digest)throws Exception{
        try(var b=client("nacos","public",pw,500)){
            ok(b.get(cat,"vm").orElseThrow().digest().equals(digest),"two writers read same digest");
            var barrier=new CyclicBarrier(2);
            var executor=Executors.newFixedThreadPool(2);
            try {
                var results=new ArrayList<Future<Manager.Outcome>>();
                for(var writer:List.of(a,b)) results.add(executor.submit(()->{
                    barrier.await(5,TimeUnit.SECONDS);
                    Map<String,String> value=new LinkedHashMap<>();
                    if(writer==a) value.put("type","port");
                    value.put("value","444"); value.put("type","port");
                    return writer.publish(cat,"vm",Map.of("port",value),digest);
                }));
                var outcomes=List.of(results.get(0).get(),results.get(1).get());
                ok(Collections.frequency(outcomes,SUCCESS)==1 && !outcomes.contains(UNKNOWN),"exactly one concurrent CAS succeeds");
            } finally {executor.shutdownNow();}
        }
    }
    static void run()throws Exception{
        String pw=System.getenv("CSC_PASSWORD"), cat="machine.virtual";
        try(var invalid=client("reader","public","invalid",500)){
            denied(()->invalid.list(cat),"invalid login rejected on first operation");
        }
        try(var a=client("nacos","public",pw,500);var r=client("reader","public",pw,500);var other=client("reader","second",pw,500)){
            ok(a.create("machine","parent",fields("443"))==SUCCESS && a.create(cat,"vm",fields("443"))==SUCCESS,"explicit creates");
            ok(a.create(cat,"vm",fields("444"))==REJECTED,"duplicate create rejected");
            ok(r.list(cat).items().size()==1,"same-group exact selection");
            ok(r.list("machine*",1,1).hasMore(),"prefix pagination");
            ok(other.list("machine*").items().isEmpty(),"caller-scoped discovery");
            denied(()->other.get(cat,"vm"),"cross tenant read denied");
            ok(r.remove(cat,"vm")==REJECTED,"reader delete denied");
            ok(r.create(cat,"vm",fields("444"))==REJECTED,"reader publish denied");
            denied(()->a.remove("machine","vm"),"wrong category delete refused");
            String digest=r.get(cat,"vm").orElseThrow().digest();
            ok(a.publish(cat,"vm",fields("70000"),digest)==REJECTED,"plugin false rejected");
            ok(r.get(cat,"vm").orElseThrow().digest().equals(digest),"rejection preserved value");
            SpringApplication app=new SpringApplication(Probe.class);app.setWebApplicationType(WebApplicationType.NONE);
            try(var ctx=app.run("--spring.config.location=file:integration/java_sdk_probe/application.yml")){
                var handle=ctx.getBean(Subscriptions.class).handles().get(0);
                var first=handle.getInitialConfigs();
                ok(first.source()==Reader.Source.SERVER && first.configs().size()==1 && first.configs().get(0).digest().equals(digest)
                        && events.isEmpty(),"starter initial result, no initial callback");
                race(a,pw,cat,digest);
                ok(r.get(cat,"vm").orElseThrow().content().contains("444"),"CAS write persisted");
                ok(next(events,"vm",Reader.Kind.UPSERT).content().contains("444"),"native update before discovery interval");
                ok(a.publish(cat,"vm",fields("443"),digest)==REJECTED,"stale CAS refused");
                var dir=java.nio.file.Path.of(System.getenv("CSC_IT_DIR"));
                java.nio.file.Files.createFile(dir.resolve("ready"));
                while(!java.nio.file.Files.exists(dir.resolve("restarted"))) Thread.sleep(200);
                ok(events.isEmpty(),"outage produced no false delete or duplicate");
                ok(a.publish(cat,"vm",fields("443"),a.get(cat,"vm").orElseThrow().digest())==SUCCESS,"conditional update after restart");
                ok(next(events,"vm",Reader.Kind.UPSERT).content().contains("443"),"post-restart reconciliation");
                ok(a.publish(cat,"vm",fields("444"),a.get(cat,"vm").orElseThrow().digest())==SUCCESS,"conditional update after reconnect");
                ok(next(events,"vm",Reader.Kind.UPSERT).content().contains("444"),"post-reconnect native update");
                a.remove(cat,"vm");ok(next(events,"vm",Reader.Kind.DELETE).content()==null,"delete has no content");
            }
            a.remove(cat,"vm");ok(a.get(cat,"vm").isEmpty(),"idempotent delete");
            BlockingQueue<Reader.Event> q=new LinkedBlockingQueue<>();var h=r.subscribe(cat,q::add);
            ok(h.getInitialConfigs().configs().isEmpty(),"empty initial result");
            a.create(cat,"new",fields("443"));next(q,"new",Reader.Kind.UPSERT);
            a.create(cat,"recovered",fields("444"));next(q,"recovered",Reader.Kind.UPSERT);
            a.remove(cat,"new");next(q,"new",Reader.Kind.DELETE);
            r.unsubscribe(h);a.create(cat,"new",fields("444"));ok(q.poll(2,TimeUnit.SECONDS)==null,"unsubscribe stops delivery");
            ok(events.isEmpty(),"closed context stopped delivery");
        }
    }
}
