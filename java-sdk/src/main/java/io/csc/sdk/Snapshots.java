package io.csc.sdk;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.*;
import java.util.*;
import static java.nio.file.StandardOpenOption.*;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static io.csc.sdk.Reader.*;

/** Only committed manifests are authoritative. Serialize commits and collection across readers and processes. */
final class Snapshots {
    record Loaded(Map<Member,Value> values,Instant time) {}
    private record Entry(String group,String category,String configId,String digest,String file) {
        Member member() { return new Member(category,group,configId); }
    }
    private record Manifest(int version,String scope,String selector,String lastFullSyncTime,List<Entry> members) {}
    private final Cache cache;
    private final String selector,scope;
    private final Path folder,manifest;
    private static final Object mutex=new Object();

    Snapshots(Transport http,Cache cache,String selector) {
        this.cache=cache; this.selector=selector;
        scope=key(cache.environment(),http.nacos,http.adapter,cache.application(),http.username,http.tenant);
        folder=cache.directory().toAbsolutePath().normalize().resolve(scope);
        manifest=folder.resolve(key(selector)+".json");
    }
    private static String key(String... parts) {
        StringBuilder s=new StringBuilder();
        for (String part:parts) s.append(part.length()).append(':').append(part);
        return Transport.hash("SHA-256",s.toString());
    }
    private static String body(Member m,String digest) { return key(m.group(),m.dataId(),digest)+".body"; }
    private static void secureDirectory(Path path) throws IOException {
        if (!Files.exists(path,NOFOLLOW_LINKS)) {
            if (path.getParent()!=null) secureDirectory(path.getParent());
            try { Files.createDirectory(path,PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))); }
            catch (FileAlreadyExistsException ignored) { /* concurrent creator */ }
        }
        if (!Files.isDirectory(path,NOFOLLOW_LINKS) || !path.toRealPath().equals(path)) throw new IOException("Unsafe snapshot path");
    }
    private interface Work<T> { T run() throws IOException; }
    private <T> T locked(Work<T> work) throws IOException {
        synchronized(mutex) {
            secureDirectory(folder);
            if (!Files.getPosixFilePermissions(folder,NOFOLLOW_LINKS).equals(PosixFilePermissions.fromString("rwx------")))
                throw new IOException("Snapshot directory must be private");
            try (var file=FileChannel.open(folder.resolve(".lock"),Set.of(CREATE,WRITE,NOFOLLOW_LINKS),
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                 var lock=file.lock()) { return work.run(); }
        }
    }
    private void syncDirectory() throws IOException {
        try (var dir=FileChannel.open(folder,READ)) { dir.force(true); }
    }
    private void replace(Path target,byte[] bytes) throws IOException {
        Path tmp=Files.createTempFile(folder,"pending-",".tmp",PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        try {
            try (var out=FileChannel.open(tmp,WRITE,NOFOLLOW_LINKS)) {
                ByteBuffer buf=ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) out.write(buf);
                out.force(true);
            }
            Files.move(tmp,target,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
            syncDirectory();
        } finally { Files.deleteIfExists(tmp); }
    }
    private static String text(Path path) throws IOException {
        if (!Files.isRegularFile(path,NOFOLLOW_LINKS)) throw new IOException("Missing snapshot file");
        return Files.readString(path);
    }
    private Manifest read(Path file) throws IOException {
        var doc=Transport.JSON.readValue(text(file),Manifest.class);
        if (doc.version()!=1 || !scope.equals(doc.scope()) || !file.equals(folder.resolve(key(doc.selector())+".json"))
                || doc.members()==null) throw new IOException("Invalid manifest");
        Set<String> seen=new HashSet<>();
        for (Entry e:doc.members()) {
            if (Transport.required(e.configId()).isBlank() || !group(e.category()).equals(e.group()) || !matches(doc.selector(),e.category())
                    || !e.digest().matches("[0-9a-f]{32}") || !body(e.member(),e.digest()).equals(e.file())
                    || !seen.add(key(e.group(),e.configId()))) throw new IOException("Invalid snapshot member");
        }
        return doc;
    }
    Loaded load(Instant now) {
        if (!cache.enabled() || !cache.allowOfflineStartup() || !Files.exists(manifest,NOFOLLOW_LINKS)) return null;
        try {
            return locked(()->{
                Manifest doc=read(manifest);
                var time=Instant.parse(doc.lastFullSyncTime());
                if (!selector.equals(doc.selector()) || time.isAfter(now) || (cache.maxAge()!=null &&
                        Duration.between(time,now).compareTo(cache.maxAge())>0)) return null;
                Map<Member,Value> values=new LinkedHashMap<>();
                for (var entry:doc.members()) values.put(entry.member(),verified(entry.category(),entry.configId(),
                        text(folder.resolve(entry.file())),entry.digest()));
                return new Loaded(values,time);
            });
        } catch (IOException | RuntimeException e) { return null; }
    }
    void save(Map<Member,Value> values,Instant time) throws IOException {
        if (!cache.enabled()) return;
        locked(()->{
            List<Entry> entries=new ArrayList<>();
            for (var pair:values.entrySet()) {
                var m=pair.getKey(); var v=pair.getValue();
                String ref=body(m,v.digest()); Path file=folder.resolve(ref);
                if (!Files.isRegularFile(file,NOFOLLOW_LINKS) || !text(file).equals(v.content()))
                    replace(file,v.content().getBytes(StandardCharsets.UTF_8));
                entries.add(new Entry(m.group(),m.category(),m.dataId(),v.digest(),ref));
            }
            replace(manifest,Transport.JSON.writeValueAsBytes(new Manifest(1,scope,selector,time.toString(),entries)));
            collect(); return null;
        });
    }
    // A confirmed deletion applies to every overlapping selector, even an inactive one.
    void forget(Member member) throws IOException { invalidate(member,false); }
    void revoke(Member member) throws IOException { invalidate(member,true); }
    private void invalidate(Member member,boolean revoke) throws IOException {
        if (!cache.enabled() || !Files.exists(folder,NOFOLLOW_LINKS)) return;
        locked(()->{
            try (var files=Files.newDirectoryStream(folder,"*.json")) {
                for (Path file:files) {
                    if (member==null) { Files.delete(file); continue; }
                    Manifest doc;
                    try { doc=read(file); } catch (IOException | RuntimeException e) { Files.delete(file); continue; }
                    var kept=doc.members().stream().filter(e->!member.equals(e.member())).toList();
                    if (kept.size()==doc.members().size()) continue;
                    if (revoke) Files.delete(file);
                    else replace(file,Transport.JSON.writeValueAsBytes(new Manifest(1,scope,doc.selector(),doc.lastFullSyncTime(),kept)));
                }
            }
            syncDirectory(); collect(); return null;
        });
    }
    private void collect() throws IOException {
        Set<String> live=new HashSet<>();
        try (var files=Files.newDirectoryStream(folder,"*.json")) {
            for (Path file:files) {
                try { for (Entry e:read(file).members()) live.add(e.file()); }
                catch (IOException | RuntimeException e) { return; } // Never guess which bodies an unreadable manifest needs.
            }
        }
        try (var files=Files.newDirectoryStream(folder)) {
            for (Path file:files) {
                String name=file.getFileName().toString();
                if ((name.endsWith(".body") && !live.contains(name)) || name.endsWith(".tmp")) Files.delete(file);
            }
        }
    }
}
