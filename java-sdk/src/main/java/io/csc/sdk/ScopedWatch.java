package io.csc.sdk;

import com.alibaba.nacos.api.config.remote.request.ConfigBatchListenRequest;
import com.alibaba.nacos.api.config.remote.request.ConfigChangeNotifyRequest;
import com.alibaba.nacos.api.config.remote.response.ConfigChangeNotifyResponse;
import com.alibaba.nacos.common.remote.ConnectionType;
import com.alibaba.nacos.common.remote.client.*;
import java.net.URI;
import java.util.*;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

/** Single-resource listen envelopes for Nacos 3.3.1 group-scoped authorization. */
final class ScopedWatch implements AutoCloseable {
    private record Key(String group, String id) {}
    private final Map<Key,Set<Runnable>> active = new HashMap<>();
    private final Transport http;
    private final RpcClient rpc;
    private final String name = "csc-config-" + UUID.randomUUID();
    private boolean started;

    ScopedWatch(Transport http, Executor worker, Consumer<Boolean> connectionChanged) {
        this.http = http;
        String addr = URI.create(http.nacos).getRawAuthority();
        rpc = RpcClientFactory.createClient(name, ConnectionType.GRPC, Map.of("source","sdk","module","config"));
        rpc.serverListFactory(new ServerListFactory() {
            public String getCurrentServer() { return addr; }
            public String genNextServer() { return addr; }
            public List<String> getServerList() { return List.of(addr); }
        });
        rpc.setTenant(http.tenant);
        rpc.registerServerRequestHandler((req, connection) -> {
            if (!(req instanceof ConfigChangeNotifyRequest n)) return null;
            if (http.tenant.equals(n.getTenant())) worker.execute(() -> fire(new Key(n.getGroup(),n.getDataId())));
            return new ConfigChangeNotifyResponse();
        });
        rpc.registerConnectionListener(new ConnectionEventListener() {
            public void onDisConnect(Connection c) { connectionChanged.accept(false); }
            public void onConnected(Connection c) { connectionChanged.accept(true); }
        });
    }
    private void request(Key key,boolean listen) throws Exception {
        var req = new ConfigBatchListenRequest();
        req.setTenant(http.tenant); req.setGroup(key.group); req.setDataId(key.id);
        req.setListen(listen); req.addConfigListenContext(key.group,key.id,http.tenant,"");
        req.putHeader("accessToken",http.login());
        var result = rpc.request(req,5000);
        if (!result.isSuccess()) {
            if (result.getErrorCode()==401 || result.getErrorCode()==403) throw new Transport.Refused(result.getErrorCode());
            throw new java.io.IOException("Native listen unavailable");
        }
    }
    synchronized void add(Reader.Member m,Runnable callback) throws Exception {
        if (!started) { rpc.start(); started=true; }
        Key k = new Key(m.group(),m.dataId());
        // Idempotent renewal also repairs a registration that failed during reconnect.
        request(k,true);
        active.computeIfAbsent(k,ignored -> new HashSet<>()).add(callback);
    }
    synchronized void remove(Reader.Member m,Runnable callback) {
        Key k = new Key(m.group(),m.dataId());
        var listeners = active.get(k);
        if (listeners!=null && listeners.remove(callback) && listeners.isEmpty()) {
            active.remove(k);
            try { request(k,false); } catch(Exception e) { /* local registration already removed */ }
        }
    }
    private void fire(Key k) {
        List<Runnable> callbacks;
        synchronized(this) { callbacks=List.copyOf(active.getOrDefault(k,Set.of())); }
        callbacks.forEach(Runnable::run);
    }
    public void close() throws Exception { RpcClientFactory.destroyClient(name); }
}
