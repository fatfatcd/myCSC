package io.csc.sdk;

import java.util.*;

public final class Manager extends Reader {
    public Manager(String nacos,String adapter,String tenant,String username,String password,long refreshMillis) throws Exception {
        super(nacos,adapter,tenant,username,password,refreshMillis);
    }
    public void publish(String category,String id,Map<String,?> fields) throws Exception { publish(category,id,fields,null); }
    public void publish(String category,String id,Map<String,?> fields,String expectedDigest) throws Exception {
        if (fields.containsKey("category") || fields.containsKey("configId")) throw new IllegalArgumentException("Reserved field");
        Map<String,Object> obj=new LinkedHashMap<>(fields); obj.put("category",category); obj.put("configId",id);
        var p=new HashMap<>(http.params(category,id)); p.put("content",Transport.JSON.writeValueAsString(obj)); p.put("type","json");
        write("POST",p,expectedDigest);
    }
    public void remove(String category,String id) throws Exception {
        if (get(category,id).isPresent()) write("DELETE",http.params(category,id),null);
    }
    private void write(String method,Map<String,String> params,String cas) throws Exception {
        var j=http.call(method,http.config(),params,cas);
        if (!j.isBoolean() || !j.booleanValue()) throw new IllegalStateException("Nacos refused configuration change");
    }
}
