package io.csc.sdk;

import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;
import static io.csc.sdk.Reader.*;

class SubscriptionTest extends SubscriptionFixture {
    @Test void filteredMembershipIsNotProofOfDeletionAndRevocationPurgesSnapshot() throws Exception {
        remote.put("a","1");
        try (var r=reader(50); var h=r.subscribe("machine*",events::add)) {
            Instant sync=h.getInitialConfigs().lastFullSyncTime();
            filtered=true;
            await(()->h.status().lastFullSyncTime().isAfter(sync));
            assertEquals(1,h.status().memberCount());
            revoked=true;
            await(()->h.status().state()==State.FAILED && notifications.isEmpty());
            assertTrue(events.isEmpty());
            offline=true;
            try (var other=reader(1000); var k=other.subscribe("machine*",events::add)) {
                assertThrows(TimeoutException.class,()->k.getInitialConfigs(Duration.ofMillis(300)));
            }
            remote.put("a","2"); revoked=filtered=offline=false;
            await(()->h.status().state()==State.READY);
            assertEquals(Kind.UPSERT,events.poll(2,TimeUnit.SECONDS).kind());
        }
    }
    private static void await(BooleanSupplier check) throws Exception {
        long end = System.nanoTime()+TimeUnit.SECONDS.toNanos(4);
        while (!check.getAsBoolean() && System.nanoTime()<end) Thread.sleep(10);
        assertTrue(check.getAsBoolean());
    }
    private void change(String id,String v) {
        remote.put(id,v);
        notifications.get(id).run();
    }
    @Test void partialLoadNeverLeaksAndLaterChangesWaitForAcquisition() throws Exception {
        for (int i=0;i<15;i++) remote.put("vm"+i,"1");
        broken = "vm9";
        try (var r=reader(40); var h=r.subscribe("machine*",events::add)) {
            assertTrue(partial.await(2,TimeUnit.SECONDS));
            assertFalse(h.status().initialComplete());
            change("vm0","2");
            broken = null;
            await(()->h.status().state()==State.READY);
            assertNull(events.poll(150,TimeUnit.MILLISECONDS));
            var first = h.getInitialConfigs(Duration.ofSeconds(3));
            assertEquals(15,first.configs().size());
            assertTrue(first.configs().get(0).content().contains("\"v\":1"));
            assertEquals(Source.SERVER,first.source());
            assertThrows(IllegalStateException.class,h::getInitialConfigs);
            assertTrue(events.poll(2,TimeUnit.SECONDS).content().contains("\"v\":2"));
            assertNull(events.poll(100,TimeUnit.MILLISECONDS));
        }
    }
    @Test void discoveryOutageStillAllowsLiveChangesWithoutFalseRecovery() throws Exception {
        remote.put("a","1");
        BlockingQueue<State> states=new LinkedBlockingQueue<>();
        try (var r=reader(50); var h=r.subscribe("machine*",events::add)) {
            h.getInitialConfigs(); h.onStatus(s->states.add(s.state()));
            offline=true;
            assertEquals(State.DEGRADED,states.poll(2,TimeUnit.SECONDS));
            Instant last=h.status().lastFullSyncTime();
            change("a","2");
            assertEquals(Kind.UPSERT,events.poll(2,TimeUnit.SECONDS).kind());
            assertEquals(last,h.status().lastFullSyncTime());
            assertEquals(State.DEGRADED,h.status().state());
            remote.put("b","1"); offline=false;
            assertEquals(State.READY,states.poll(2,TimeUnit.SECONDS));
            assertEquals("b",events.poll(2,TimeUnit.SECONDS).configId());
        }
    }
    @Test void failedPersistenceDoesNotLoseOnlineResult() throws Exception {
        remote.put("a","1"); dir=Files.createFile(dir.resolve("not-a-directory"));
        try (var r=reader(60000); var h=r.subscribe("machine*",events::add)) {
            assertEquals(1,h.getInitialConfigs().configs().size());
            assertEquals(new Problem(ErrorType.PERSISTENCE,Stage.SNAPSHOT),h.status().lastError());
            assertEquals(State.DEGRADED,h.status().state());
        }
    }
    @Test void recoveryRechecksMissingMemberBeforeDeliveringDelete() throws Exception {
        remote.put("a","1");
        try (var r=reader(50); var h=r.subscribe("machine*",events::add)) {
            h.getInitialConfigs(); broken="a"; remote.clear();
            assertTrue(partial.await(2,TimeUnit.SECONDS));
            assertTrue(events.isEmpty()); assertEquals(1,h.status().memberCount());
            broken=null;
            assertEquals(Kind.DELETE,events.poll(2,TimeUnit.SECONDS).kind());
        }
    }
    @Test void denialIsScopedToTheAffectedMember() throws Exception {
        remote.put("a","1"); remote.put("b","1");
        try (var r=reader(50); var h=r.subscribe("machine*",events::add)) {
            h.getInitialConfigs(); revoked=true; filtered=true;
            await(()->h.status().state()==State.FAILED);
            change("b","2");
            var update=events.poll(1,TimeUnit.SECONDS);
            assertNotNull(update); assertEquals("b",update.configId());
            assertEquals(State.FAILED,h.status().state());
        }
    }
    @Test void partialRevocationStillDiscoversNewMembersWithoutCommittingPartialSync() throws Exception {
        remote.put("a","1"); remote.put("b","1");
        try (var r=reader(40); var h=r.subscribe("machine*",events::add)) {
            h.getInitialConfigs(); revoked=true;
            await(()->h.status().state()==State.FAILED);
            var last=h.status().lastFullSyncTime();
            remote.put("c","1");
            var added=events.poll(2,TimeUnit.SECONDS);
            assertNotNull(added); assertEquals("c",added.configId()); assertEquals(Kind.UPSERT,added.kind());
            remote.put("b","2");
            var changed=events.poll(2,TimeUnit.SECONDS);
            assertNotNull(changed); assertEquals("b",changed.configId()); assertEquals(Kind.UPSERT,changed.kind());
            assertEquals(State.FAILED,h.status().state());
            assertEquals(last,h.status().lastFullSyncTime());
            assertNull(new Snapshots(r.http,r.cache,"machine*").load(Instant.now()));
            assertFalse(notifications.containsKey("a"));
            revoked=false;
            await(()->h.status().state()==State.READY);
            assertTrue(h.status().lastFullSyncTime().isAfter(last));
            assertNull(events.poll(100,TimeUnit.MILLISECONDS));
        }
    }
    @Test void revocationInvalidatesAnUnacquiredBatchAndItsDeliveryBaseline() throws Exception {
        remote.put("a","1"); remote.put("b","1");
        try (var r=reader(40); var h=r.subscribe("machine*",events::add)) {
            await(()->h.status().state()==State.READY);
            revoked=true;
            await(()->h.status().state()==State.FAILED);
            assertThrows(IllegalStateException.class,h::getInitialConfigs);
            remote.put("a","2"); remote.remove("b"); remote.put("c","3"); revoked=false;
            await(()->h.status().state()==State.READY);
            var result=h.getInitialConfigs();
            assertEquals(Set.of("a","c"),new HashSet<>(result.configs().stream().map(Config::configId).toList()));
            assertTrue(result.configs().stream().noneMatch(c->c.content().contains("\"v\":1")));
            assertNull(events.poll(150,TimeUnit.MILLISECONDS));
        }
    }
    @Test void timeoutAllowsLaterAcquisitionButDoesNotRestartTheWaitBudget() throws Exception {
        offline=true; remote.put("a","1");
        try (var r=reader(40); var h=r.subscribe("machine*",events::add)) {
            assertThrows(TimeoutException.class,()->h.getInitialConfigs(200));
            assertTimeout(Duration.ofMillis(100),()->assertThrows(TimeoutException.class,()->h.getInitialConfigs(200)));
            offline=false;
            await(()->h.status().state()==State.READY);
            assertEquals("a",h.getInitialConfigs(200).configs().get(0).configId());
            assertThrows(IllegalStateException.class,h::getInitialConfigs);
        }
    }
    @Test void failedDeleteCallbackRetriesAfterDirectRead() throws Exception {
        remote.put("a","1");
        var attempts=new java.util.concurrent.atomic.AtomicInteger();
        try (var r=reader(60000); var h=r.subscribe("machine*",e->{
            events.add(e); if (attempts.getAndIncrement()==0) throw new IllegalStateException();
        })) {
            h.getInitialConfigs(); remote.clear(); notifications.get("a").run();
            assertEquals(Kind.DELETE,events.poll(2,TimeUnit.SECONDS).kind());
            assertEquals(Kind.DELETE,events.poll(2,TimeUnit.SECONDS).kind());
            await(()->h.status().state()==State.READY);
        }
    }
    @Test void timeoutUsesSubscriptionStartAndCloseWakesWaiters() throws Exception {
        offline=true;
        try (var r=reader(60000); var h=r.subscribe("machine*",events::add)) {
            Thread.sleep(200);
            assertTimeout(Duration.ofMillis(100),()->assertThrows(TimeoutException.class,
                    ()->h.getInitialConfigs(Duration.ofMillis(150))));
            var waiter=CompletableFuture.supplyAsync(()->assertThrows(ClosedException.class,h::getInitialConfigs));
            h.close(); h.close(); waiter.get(1,TimeUnit.SECONDS);
            assertEquals(State.CLOSED,h.status().state());
        }
    }
    @Test void offlineSnapshotAndRecoveryOnlyDeliverDifferences() throws Exception {
        remote.put("a","1"); remote.put("b","1");
        Instant sync;
        try (var r=reader(60000); var h=r.subscribe("machine*",events::add)) {
            sync=h.getInitialConfigs().lastFullSyncTime();
        }
        offline=true;
        try (var r=reader(60000); var h=r.subscribe("machine*",events::add)) {
            var first=h.getInitialConfigs(Duration.ofSeconds(2));
            assertEquals(Source.CACHE,first.source()); assertEquals(sync,first.lastFullSyncTime());
            assertEquals(State.DEGRADED,first.state()); assertEquals(2,first.configs().size());
            remote.remove("a"); remote.put("c","2"); offline=false;
            await(()->h.status().state()==State.READY);
            await(()->events.size()==2);
            assertEquals(Set.of("DELETE:a","UPSERT:c"),new HashSet<>(events.stream().map(e->e.kind()+":"+e.configId()).toList()));
            assertTrue(h.status().lastFullSyncTime().isAfter(sync));
        }
        denied=true;
        try (var r=reader(60000); var h=r.subscribe("machine*",events::add)) {
            assertThrows(IllegalStateException.class,h::getInitialConfigs);
            assertEquals(State.FAILED,h.status().state());
        }
    }
    @Test void emptyManifestReplacesOldMembers() throws Exception {
        remote.put("a","1");
        for(int i=0;i<3;i++) {
            try (var r=reader(60000); var h=r.subscribe("machine*",events::add)) {
                var first=h.getInitialConfigs();
                assertEquals(i==0?1:0,first.configs().size());
                assertEquals(i==2?Source.CACHE:Source.SERVER,first.source());
            }
            remote.clear(); offline=i==1;
        }
    }
    @Test void failedCallbackRetriesAfterReadAndNewDigestBypassesDelay() throws Exception {
        remote.put("a","1");
        try (var r=reader(40); var h=r.subscribe("machine*",e->{events.add(e); if(e.content().contains("\"v\":2")) throw new RuntimeException("private");})) {
            h.getInitialConfigs(); change("a","2");
            assertNotNull(events.poll(2,TimeUnit.SECONDS));
            await(()->h.status().state()==State.DEGRADED);
            assertFalse(h.status().toString().contains("private"));
            change("a","2"); assertNull(events.poll(700,TimeUnit.MILLISECONDS));
            assertNotNull(events.poll(1,TimeUnit.SECONDS));
            change("a","3"); assertTrue(events.poll(800,TimeUnit.MILLISECONDS).content().contains("\"v\":3"));
            await(()->h.status().state()==State.READY);
        }
    }
    @Test void blockedCallbackDoesNotBlockOtherMembersOrReplayIntermediateVersions() throws Exception {
        remote.put("a","1"); remote.put("b","1");
        CountDownLatch release=new CountDownLatch(1);
        try (var r=reader(60000); var h=r.subscribe("machine*",e->{
            events.add(e);
            if(e.configId().equals("a")) try {release.await(5,TimeUnit.SECONDS);} catch(InterruptedException ex){throw new AssertionError(ex);}
        })) {
            h.getInitialConfigs(); change("a","2");
            assertEquals("a",events.poll(2,TimeUnit.SECONDS).configId());
            for (int v=3;v<=102;v++) change("a",String.valueOf(v));
            change("b","2");
            assertEquals("b",events.poll(2,TimeUnit.SECONDS).configId());
            release.countDown();
            assertTrue(events.poll(2,TimeUnit.SECONDS).content().contains("\"v\":102"));
        } finally {release.countDown();}
    }
}
