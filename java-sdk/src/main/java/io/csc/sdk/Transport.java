package io.csc.sdk;

import com.fasterxml.jackson.databind.*;
import java.net.*;
import java.net.http.*;
import java.io.IOException;
import java.security.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

final class Transport {
    static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    static final class Refused extends IllegalStateException {
        final int code;
        Refused(int code) { super("Access refused: "+code); this.code=code; }
    }
    static final class Invalid extends IllegalStateException {
        Invalid() { super("Invalid server response or instance identity"); }
    }
    static final class LoginFailure extends IllegalStateException {
        LoginFailure(Exception cause) { super("Login failed",cause); }
    }
    final String nacos, adapter, tenant;
    final String username;
    private final String password;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private String token;
    private long refreshAt;

    Transport(String nacos, String adapter, String tenant, String username, String password) throws Exception {
        this.nacos = base(nacos); this.adapter = base(adapter);
        this.tenant = required(tenant); this.username = required(username); this.password = required(password);
    }
    static String hash(String algorithm,String text) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance(algorithm).digest(text.getBytes(StandardCharsets.UTF_8))); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    static String md5(String text) { return hash("MD5",text); }
    static JsonNode parse(String body) {
        try { return JSON.readTree(body); } catch (IOException e) { throw new Invalid(); }
    }
    static String required(String s) {
        if (s == null || s.isBlank()) throw new IllegalArgumentException("Missing parameter");
        return s;
    }
    private static String base(String s) {
        URI u;
        try { u=URI.create(required(s)); } catch (IllegalArgumentException e) { throw new IllegalArgumentException("Invalid endpoint"); }
        if (u.getScheme()==null || !Set.of("http","https").contains(u.getScheme()) || u.getHost()==null || u.getUserInfo()!=null
                || u.getPort()>65535 || u.getPort()==0
                || u.getQuery()!=null || u.getFragment()!=null) throw new IllegalArgumentException("Invalid endpoint");
        return s.replaceAll("/+$", "");
    }
    private static String encode(String s) { return URLEncoder.encode(s, StandardCharsets.UTF_8); }
    private HttpResponse<String> send(String method, String url, Map<String,String> params, String bearer, String cas) throws Exception {
        String form = params.entrySet().stream().map(e -> encode(e.getKey())+"="+encode(e.getValue())).collect(Collectors.joining("&"));
        boolean post = method.equals("POST");
        var b = HttpRequest.newBuilder(URI.create(url+(post?"":"?"+form))).timeout(Duration.ofSeconds(5));
        if (bearer!=null) b.header("Authorization", "Bearer "+bearer);
        if (cas!=null) b.header("casMd5", required(cas));
        if (post) b.header("Content-Type","application/x-www-form-urlencoded");
        return client.send(b.method(method, post?HttpRequest.BodyPublishers.ofString(form):HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }
    synchronized String login() throws Exception {
        if (token!=null && System.nanoTime()<refreshAt) return token;
        try { return authenticate(); }
        catch (Exception e) { throw new LoginFailure(e); }
    }
    private String authenticate() throws Exception {
        var r = send("POST",nacos+"/v3/auth/user/login",Map.of("username",username,"password",password),null,null);
        check(r.statusCode());
        var j = parse(r.body());
        if (!j.path("accessToken").isTextual() || j.path("accessToken").asText().isBlank()) throw new Refused(401);
        token = j.get("accessToken").asText();
        refreshAt = System.nanoTime()+Duration.ofSeconds(Math.max(0,j.path("tokenTtl").asLong()/2)).toNanos();
        return token;
    }
    synchronized void expire() { token=null; }
    private static void check(int code) throws IOException {
        if (code==401 || code==403) throw new Refused(code);
        if (code>=500 || code==429 || code==408) throw new IOException("Upstream unavailable");
        if (code!=200) throw new Invalid();
    }
    JsonNode read(String url,Map<String,String> params) throws Exception {
        for (int attempt=0;;attempt++) {
            var r = send("GET",url,params,login(),null);
            int status=r.statusCode();
            if (status==401 && attempt==0) { expire(); continue; }
            if (status!=404 || !url.equals(config())) check(status);
            var j=parse(r.body());
            int code=j.path("code").asInt(-1);
            if (code==401 && attempt==0) { expire(); continue; }
            if (code==403 || code==401) throw new Refused(code);
            if (url.equals(config()) && j.path("code").isIntegralNumber() && code==20004) return null;
            if (status!=200 || (url.equals(config()) && code!=0) || !j.hasNonNull("data")) throw new Invalid();
            return j.get("data");
        }
    }
    Manager.Outcome write(String method,Map<String,String> params,String cas) throws Exception {
        try {
            String bearer=login();
            var response=send(method,config(),params,bearer,cas);
            int status=response.statusCode();
            if (status==401 || status==403) { expire(); return Manager.Outcome.REJECTED; }
            if (status==413 && method.equals("POST")) return Manager.Outcome.REJECTED;
            if (status>=500) return Manager.Outcome.UNKNOWN;
            var body=parse(response.body());
            int code=body.path("code").asInt(-1);
            if (code==409 && (status==200 || status==409)) return Manager.Outcome.CONFLICT;
            if (code==401 || code==403 || (body.path("data").isBoolean() && !body.get("data").booleanValue()))
                return Manager.Outcome.REJECTED;
            if (status==200 && body.path("code").isIntegralNumber() && code==0 && body.path("data").isBoolean())
                return Manager.Outcome.SUCCESS;
        } catch (LoginFailure e) {
            if (e.getCause() instanceof InterruptedException) Thread.currentThread().interrupt();
            return Manager.Outcome.REJECTED;
        } catch (Refused e) { return Manager.Outcome.REJECTED; }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        catch (IOException | Invalid e) { /* Never replay a write after an ambiguous response. */ }
        return Manager.Outcome.UNKNOWN;
    }
    String config() { return nacos+"/v3/admin/cs/config"; }
    Map<String,String> params(String category,String id) {
        return Map.of("namespaceId",tenant,"groupName",Reader.group(category),"dataId",required(id));
    }
}
