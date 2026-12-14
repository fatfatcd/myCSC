package io.csc.sdk;

import java.util.*;

public final class Manager extends Reader {
    public enum Outcome { SUCCESS, REJECTED, CONFLICT, UNKNOWN }
    public static final String NOT_EXISTS="NOT_EXISTS";
    public Manager(String nacos,String adapter,String tenant,String username,String password,long refreshMillis) throws Exception {
        super(nacos,adapter,tenant,username,password,refreshMillis);
    }
    public Manager(String nacos,String adapter,String tenant,String username,String password,long refreshMillis,Cache cache) throws Exception {
        super(nacos,adapter,tenant,username,password,refreshMillis,cache);
    }
    public Outcome create(String category,String id,Map<String,?> fields) throws Exception {
        return publish(category,id,fields,NOT_EXISTS);
    }
    public Outcome publish(String category,String id,Map<String,?> fields) {
        throw new IllegalArgumentException("Explicit NOT_EXISTS or previous MD5 required");
    }
    public Outcome publish(String category,String id,Map<String,?> fields,String expectedDigest) throws Exception {
        if (!NOT_EXISTS.equals(expectedDigest) && (expectedDigest==null || !expectedDigest.matches("[a-fA-F0-9]{32}")))
            throw new IllegalArgumentException("Explicit NOT_EXISTS or previous MD5 required");
        if (fields.containsKey("category") || fields.containsKey("configId")) throw new IllegalArgumentException("Reserved field");
        Map<String,Object> obj=new LinkedHashMap<>(fields); obj.put("category",category); obj.put("configId",id);
        var p=new HashMap<>(http.params(category,id)); p.put("content",Transport.JSON.writeValueAsString(obj)); p.put("type","json");
        return http.write("POST",p,expectedDigest);
    }
    public Outcome remove(String category,String id) throws Exception {
        try {
            return get(category,id).isEmpty()?Outcome.SUCCESS:http.write("DELETE",http.params(category,id),null);
        } catch (Transport.Refused | Transport.LoginFailure e) { return Outcome.REJECTED; }
    }
}
