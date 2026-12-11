package io.csc.sdk;

import com.fasterxml.jackson.databind.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

final class Transport {
    static final ObjectMapper JSON = new ObjectMapper();
    final String nacos, adapter, tenant;
    private final String username, password;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private String token;
    private long refreshAt;

    Transport(String nacos, String adapter, String tenant, String username, String password) throws Exception {
        this.nacos = base(nacos); this.adapter = base(adapter);
        this.tenant = required(tenant); this.username = required(username); this.password = required(password);
        login();
    }
    static String required(String s) {
        if (s == null || s.isBlank()) throw new IllegalArgumentException("Missing parameter");
        return s;
    }
    private static String base(String s) {
        URI u = URI.create(s);
        if (!Set.of("http","https").contains(u.getScheme()) || u.getHost()==null || u.getUserInfo()!=null
                || u.getQuery()!=null || u.getFragment()!=null) throw new IllegalArgumentException("Invalid endpoint");
        return s.replaceAll("/+$", "");
    }
    private static String encode(String s) { return URLEncoder.encode(s, StandardCharsets.UTF_8); }
    private HttpResponse<String> send(String method, String url, Map<String,String> params, String bearer, String cas) throws Exception {
        String form = params.entrySet().stream().map(e -> encode(e.getKey())+"="+encode(e.getValue())).collect(Collectors.joining("&"));
        boolean post = method.equals("POST");
        var b = HttpRequest.newBuilder(URI.create(url+(post?"":"?"+form))).timeout(Duration.ofSeconds(10));
        if (bearer!=null) b.header("Authorization", "Bearer "+bearer);
        if (cas!=null) b.header("casMd5", required(cas));
        if (post) b.header("Content-Type","application/x-www-form-urlencoded");
        return client.send(b.method(method, post?HttpRequest.BodyPublishers.ofString(form):HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }
    synchronized String login() throws Exception {
        if (token!=null && System.nanoTime()<refreshAt) return token;
        var r = send("POST",nacos+"/v3/auth/user/login",Map.of("username",username,"password",password),null,null);
        if (r.statusCode()!=200) throw new IllegalStateException("Login failed: HTTP "+r.statusCode());
        var j = JSON.readTree(r.body());
        token = required(j.path("accessToken").textValue());
        refreshAt = System.nanoTime()+Duration.ofSeconds(Math.max(0,j.path("tokenTtl").asLong()/2)).toNanos();
        return token;
    }
    JsonNode call(String method,String url,Map<String,String> params,String cas) throws Exception {
        var key = login();
        var r = send(method,url,params,key,cas);
        if (r.statusCode()==401) {
            synchronized(this) { if (key.equals(token)) token=null; }
            r = send(method,url,params,login(),cas);
        }
        var j = JSON.readTree(r.body());
        if (url.equals(config()) && method.equals("GET") && j.path("code").asInt(-1)==20004) return null;
        if (r.statusCode()!=200 || (url.equals(config()) && j.path("code").asInt(-1)!=0) || !j.has("data"))
            throw new IllegalStateException("Request failed: HTTP "+r.statusCode()+", code="+j.path("code").asInt(-1));
        return j.get("data");
    }
    String config() { return nacos+"/v3/admin/cs/config"; }
    Map<String,String> params(String category,String id) {
        return Map.of("namespaceId",tenant,"groupName",Reader.group(category),"dataId",required(id));
    }
}
