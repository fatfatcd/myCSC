package io.csc.sdk;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

class ManagementTest {
    private HttpServer server;
    private Manager client;
    private final AtomicInteger logins = new AtomicInteger();
    private final List<String> writes = Collections.synchronizedList(new ArrayList<>());
    private volatile String reply = "{\"code\":0,\"data\":true}";
    private volatile int status = 200;
    private volatile int loginStatus = 200;

    @BeforeEach void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                String body = reply;
                int code = status;
                if (exchange.getRequestURI().getPath().endsWith("login")) {
                    logins.incrementAndGet();
                    body = "{\"accessToken\":\"test\",\"tokenTtl\":300}";
                    code = loginStatus;
                } else writes.add(exchange.getRequestHeaders().getFirst("casMd5"));
                if (body == null) return;
                exchange.sendResponseHeaders(code,body.length());
                exchange.getResponseBody().write(body.getBytes());
            }
        });
        server.start();
        String base = "http://127.0.0.1:"+server.getAddress().getPort();
        client = new Manager(base,base,"demo","user","test",100);
    }
    @AfterEach void stop() throws Exception {
        server.stop(0);
        if (client!=null) client.close();
    }
    @Test void constructorDoesNotLogin() { assertEquals(0,logins.get()); }
    @Test void payloadTooLargeIsExplicitRejectionEvenWithoutJson() throws Exception {
        status=413; reply="Payload Too Large";
        assertEquals(Manager.Outcome.REJECTED,client.create("machine","vm",Map.of()));
        assertEquals(List.of("NOT_EXISTS"),writes);
    }
    @Test void authenticationFailureIdentifiesLoginStage() throws Exception {
        loginStatus=403;
        try (var h=client.subscribe("machine*",event->{})) {
            assertThrows(IllegalStateException.class,h::getInitialConfigs);
            assertEquals(new Reader.Problem(Reader.ErrorType.DENIED,Reader.Stage.LOGIN),h.status().lastError());
            assertTrue(writes.isEmpty());
        }
    }
    @Test void expiredTokenIsRenewedJustOnceAndNeverAnonymous() {
        status=401;
        assertThrows(Transport.Refused.class,()->client.get("machine","vm"));
        assertEquals(2,logins.get());
    }
    @Test void noUnconditionalPublish() {
        assertThrows(IllegalArgumentException.class,()->client.publish("machine","vm",Map.of()));
        for (String cas : new String[]{null,""," ","abcd","z".repeat(32)})
            assertThrows(IllegalArgumentException.class,()->client.publish("machine","vm",Map.of(),cas));
        assertTrue(writes.isEmpty());
    }
    @Test void invalidSelectorRejectedBeforeScheduling() {
        for (String selector : List.of("*","a**","a*b"," "))
            assertThrows(IllegalArgumentException.class,()->client.subscribe(selector,e->{}));
    }
    @Test void conditionalWritesAndIndeterminateReply() throws Exception {
        String md5 = "a".repeat(32);
        assertEquals(Manager.Outcome.SUCCESS,client.create("machine","vm",Map.of()));
        reply = "{\"code\":0,\"data\":false}";
        assertEquals(Manager.Outcome.REJECTED,client.publish("machine","vm",Map.of(),md5));
        reply = "{\"code\":409,\"data\":false}";
        status = 409;
        assertEquals(Manager.Outcome.CONFLICT,client.publish("machine","vm",Map.of(),md5));
        reply = null;
        assertEquals(Manager.Outcome.UNKNOWN,client.publish("machine","vm",Map.of(),md5));
        assertEquals(List.of("NOT_EXISTS",md5,md5,md5),writes);
    }
    @Test void failedReadDoesNotImplyDeletion() throws Exception {
        status = 503;
        reply = "{\"code\":20004}";
        assertThrows(Exception.class,()->client.get("machine","vm"));
        status = 404;
        assertTrue(client.get("machine","vm").isEmpty());
    }
}
