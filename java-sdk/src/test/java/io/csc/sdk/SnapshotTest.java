package io.csc.sdk;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static io.csc.sdk.Reader.*;

class SnapshotTest {
    @TempDir Path dir;
    private final Instant now=Instant.parse("2026-12-01T00:00:00Z");
    private final Member vm=new Member("machine.vm","machine","vm");
    private Value value(int n) {
        String raw="{ \"category\":\"machine.vm\",\"configId\":\"vm\",\"v\":"+n+"}";
        return new Value(raw,Transport.md5(raw));
    }
    private Snapshots store(String user,String selector) throws Exception {
        return new Snapshots(new Transport("http://localhost:8848","http://localhost:8000","demo",user,"private"),
                new Cache(true,dir,true,Duration.ofDays(1)),selector);
    }
    @Test void scopedAndAgeCheckedUsingFullSyncTime() throws Exception {
        var s=store("user","machine*");
        s.save(Map.of(vm,value(1)),now);
        assertEquals(value(1),s.load(now.plus(Duration.ofDays(1))).values().get(vm));
        assertNull(s.load(now.plus(Duration.ofDays(1)).plusMillis(1)));
        assertNull(store("other","machine*").load(now));
        assertNull(store("user","machine.vm").load(now));
        try (var files=Files.walk(dir)) {
            for (Path p:files.filter(Files::isRegularFile).toList()) assertFalse(Files.readString(p).contains("private"));
        }
    }
    @Test void diskAndOfflineStartupSwitchesAreIndependent() throws Exception {
        var http=new Transport("http://localhost:8848","http://localhost:8000","demo","user","private");
        var disabled=new Snapshots(http,new Cache(false,dir,true,null),"machine*");
        var onlineOnly=new Snapshots(http,new Cache(true,dir,false,null),"machine*");
        var normal=new Snapshots(http,new Cache(true,dir,true,null),"machine*");
        disabled.save(Map.of(vm,value(1)),now);
        assertNull(normal.load(now));
        onlineOnly.save(Map.of(vm,value(2)),now);
        assertNull(disabled.load(now)); assertNull(onlineOnly.load(now));
        assertEquals(value(2),normal.load(now.plus(Duration.ofDays(30))).values().get(vm));
    }
    @Test void overlappingSelectorsRetainOnlyCommittedVersionsAndShareDeletion() throws Exception {
        var a=store("user","machine*"); var b=store("user","machine.vm");
        a.save(Map.of(vm,value(1)),now); b.save(Map.of(vm,value(1)),now);
        a.save(Map.of(vm,value(2)),now);
        assertEquals(value(1),b.load(now).values().get(vm));
        assertEquals(value(2),a.load(now).values().get(vm));
        a.forget(vm);
        assertTrue(a.load(now).values().isEmpty()); assertTrue(b.load(now).values().isEmpty());
    }
    @Test void corruptBodyOrManifestIsNeverRecovered() throws Exception {
        var s=store("user","machine*");
        s.save(Map.of(vm,value(1)),now);
        try (var files=Files.walk(dir)) {
            Path raw=files.filter(f->f.toString().endsWith(".body")).findFirst().orElseThrow();
            Files.writeString(raw,value(2).content());
            assertNull(s.load(now));
            Files.writeString(raw,value(1).content());
        }
        try (var files=Files.walk(dir)) {
            Path manifest=files.filter(f->f.toString().endsWith(".json")).findFirst().orElseThrow();
            Files.writeString(manifest,"{}"); assertNull(s.load(now));
        }
    }
}
