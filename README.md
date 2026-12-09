# Lake V3

[![Go Version](https://img.shields.io/badge/go-%3E%3D1.25-blue)](https://golang.org/)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Latest tag](https://img.shields.io/github/v/tag/hkloudou/lake?sort=semver)](https://github.com/hkloudou/lake/tags)

> Lake is a time-ordered delta journal for a JSON document: a write appends a
> time-sequenced patch, a read folds the patches in order into the current
> document. Delta bodies live in object storage, the ordering index in Redis;
> history can be snapshotted and pruned. It is not a data lake — the name only
> borrows "bodies in object storage".

> **⚠️ Status: not production-ready.** No current release is sanctioned for
> production use — v3 is alpha (its public API may still change before `v3.0.0`
> stable), and the v2 line is not recommended for new production use either.
> See [Migrating from v2 to v3](#-migrating-from-v2-to-v3).

## ✨ Key Features

- **🔒 Atomic Writes** — direct-upload then notify; the index entry (and its
  tsSeq) is allocated only after the upload succeeds, so a slow / aborted upload
  never appears in the index — no pending phase, nothing to roll back. Notify is
  idempotent, so a client retry after a lost response never duplicates a write
- **📜 RFC Standard** — RFC 7396 (JSON Merge Patch), plus simple field Replace
- **⚡ One Redis call per commit** — `WriteNotify` is a single Lua call. The
  seqid space allows 999,999 writes per catalog per second, but that is a
  bound on numbering: the measured rate is about 13,000 commits per second on
  one connection to a local Redis (`BenchmarkNotify`)
- **🧩 Storage-agnostic** — Lake core imports no cloud SDK. You inject one
  `func(kind, provider, bucket) (Storage, error)` resolver; each delta records its
  own `provider://bucket/path` locator, so a catalog's bodies can span buckets/clouds
- **💾 Composable Caching** — opt-in `storage/cached` decorator (read-through Get,
  write-through Put) routes by object **Kind**: cache snapshots, skip short-lived
  deltas — so the next read skips a cold object-store fetch. The cache is a
  local directory by default, or a Redis shared between instances
- **🎯 Snapshot Acceleration** — read-path packed snapshots, async generation
- **🧮 Derived values** — a `Sampler` computes a value from the catalogs it
  declares and caches it until one of them changes; replaces v2's separate
  "meta" concept
- **🔍 Event Middleware** — `client.Use(handler)` for logging / monitoring

## 🧠 How it works

A Lake **catalog** is one JSON document — but Lake never stores it whole. It keeps
an ordered log of **deltas** (one per write) plus an occasional **snapshot** (a
packed checkpoint); a read merges `snapshot + later deltas` into the current
document.

Two stores, with distinct jobs:

- **Redis — the index.** Small pointers only: per catalog, the delta log and
  the snapshots (a ZSet each). Never document bodies. It owns the
  *order* of writes — which object storage alone can't reconstruct — so it is
  **authoritative and must persist**.
- **Object storage — the bodies.** Every delta and snapshot body lives here
  (Aliyun OSS ships as a backend, memory for tests; any other store through
  your own `Storage`). Lake core imports no cloud SDK: you pass a **Resolver**,
  `func(kind, provider, bucket) (Storage, error)`, and Lake only ever calls `Get`
  / `Put` on what it returns.

Each delta stores its body's location as a portable URI `provider://bucket/path`,
so a read is just resolve-URI → `Get` (no key-derivation), and one catalog's
bodies may even span buckets or clouds.

**A write is three steps, and document bytes never pass through Lake:**

```
NewWriteHandle → reserve a UUID + a presigned PUT URL   (no Redis, no Client)
your client    → PUT the body straight to object storage
WriteNotify    → append the delta to the Redis log      (no storage write)
```

The index entry is created only at `WriteNotify`, *after* the upload succeeded —
so a slow or aborted upload never appears in the index, and there is no pending
state to roll back. `WriteNotify` commits a handle once: a retry after a lost
response finds the write's entry in the log and returns success without
appending a second delta, so a retried body can never overtake writes that
landed in between.

**A read** fetches the live snapshot + the delta log after it (1 atomic Redis
op — a Lua script returns both together, so a read can never pair a stale
snapshot with a trimmed log), loads the bodies through the resolver, and merges them. With a
snapshot target configured a fresh snapshot is written back asynchronously, off
the read's critical path (every read with new deltas by default; raise
`WithSnapMinDeltas` on large, hot catalogs — each snapshot uploads the whole
document); wrap the resolver in the recommended `storage/cached` decorator and
bodies come from cache, not a cold fetch.

**Derived data** (`NewSampler`) is memoised in Redis together with the version
of every catalog it was computed from, so a service that reads samples rather
than raw documents never touches object storage on its hot path — see *Lake is
a lazily materialized view system* under Design Philosophy.

## 🧭 Mental model

Lake is built from a few first principles, and each one removes something.
They explain what is in the API and — more often — why something is not.

1. **Lake creates one thing: the order of writes.** A body goes from the
   client straight to object storage; the only act Lake performs is the
   notify script, which reads Redis's clock, assigns the catalog's next
   `tsSeq` and appends the entry. Everything else — the merged document,
   snapshots, samples — is derived from that ordered log and can be rebuilt
   from it.
2. **A name is all the structure there is.** A catalog name is free-form
   segments joined by `/`, and Lake never parses them. Tenants, entities and
   "fields" are a convention you put in the name — `acme/c42/orders`,
   `_common/c42/profile` — and what your application calls one record may be
   several catalogs. Lake has no tenant, no schema, no parent/child relation
   and no way to list names by prefix: you already know the names you wrote.
3. **A derived value is a function of the catalogs it reads.** A `Sampler`
   declares those catalogs for a key, and its cached value is valid exactly
   while none of them has changed. That is the whole refresh rule — no timer,
   no custom predicate, no invalidation call — and it is sound only when the
   loader depends on nothing else.
4. **Two truths, everything else a cache.** Object storage is the truth for
   bodies, the index Redis is the truth for their order. Snapshots, cached
   bodies and sample values are rebuildable: losing them costs a recompute,
   never data. (The one exception is of your own making: once you `Collect`
   a catalog, the snapshots it keeps are the only copy of the history before
   them.)
5. **Fixed beats configurable.** Redis keys always start with `lake3`, an
   object path is the catalog name as it is, a Sampler takes no options.
   Every knob is a way for two processes of one deployment to disagree, so a
   knob exists only where deployments genuinely differ (where snapshots go,
   which Redis holds the cache).
6. **Lake does not delete and does not run in the background.** No
   compaction, no reaper, no timers; the only goroutine that outlives a call
   is the snapshot save a read hands off. What to keep and when to sweep is
   yours.
7. **When in doubt, leave it to the caller.** Authentication, tenancy,
   retention, body validation, upload size, "recompute on write" — each is a
   policy the embedding program already has. Lake does the part that has one
   correct answer and stays out of the rest. The price of that choice is
   written down, not hidden: see [Limitations](#-limitations).

## 🚀 Quick Start

### Installation

```bash
go get github.com/hkloudou/lake/v3@latest
```

### Basic Usage

```go
package main

import (
    "bytes"
    "context"
    "fmt"
    "log"
    "net/http"
    "time"

    "github.com/hkloudou/lake/v3"
    "github.com/hkloudou/lake/v3/storage"
    "github.com/hkloudou/lake/v3/storage/cached"
    lakefile "github.com/hkloudou/lake/v3/storage/file"
    lakeoss "github.com/hkloudou/lake/v3/storage/oss"
    "github.com/redis/go-redis/v9"
)

func main() {
    // 1. Wire the pieces explicitly — no lake.setting, no global state.
    rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
    oss, _ := lakeoss.New(lakeoss.Config{Endpoint: "oss-cn-hangzhou", AccessKey: ak, SecretKey: sk})

    // Bare backends: (kind, provider, bucket) → store. kind lets you route by
    // object class; this backend is identical for both, so it ignores kind.
    backends := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
        switch provider {
        case "oss":
            return oss.Bucket(bucket), nil
        }
        return nil, fmt.Errorf("unknown provider %q", provider)
    }

    // Recommended default: snapshots stay in the object store, and a local
    // directory in front of it answers the reads (see Read caching). Cache
    // snapshots (read on every catalog read; a save warms them write-through)
    // and skip deltas (read once, then absorbed). Routing is by Kind, so snaps
    // and deltas may even share one bucket.
    snapCache := lakefile.NewCache("/var/cache/lake", 5*time.Minute)
    resolve := cached.Resolver(backends, func(kind storage.Kind, provider, bucket string) cached.Cache {
        if kind == storage.Snap {
            return snapCache
        }
        return nil // deltas: read straight from object storage
    })

    client := lake.New(rdb, resolve,
        lake.WithSnapTarget("oss", "my-bucket"), // snapshots (cached by Kind)
    )

    ctx := context.Background()
    body := []byte(`{"name":"Alice","age":30}`)

    // 2. Mint a handle: UUID + signed PUT URL for the chosen (provider, bucket),
    //    looked up through the SAME resolver reads use — no Redis, no Client —
    //    so any process holding the OSS credentials can do this step.
    h, err := lake.NewWriteHandle(ctx, lake.WriteRequest{
        Catalog:   "users",
        Path:      "/profile",
        MergeType: lake.MergeTypeReplace,
        Provider:  "oss",
        Bucket:    "my-bucket",
    }, resolve)
    if err != nil {
        log.Fatal(err)
    }

    // 3. Upload the body directly to OSS — the caller's own PUT, bytes never
    //    pass through Lake. Send every header in h.Upload.Headers verbatim.
    req, _ := http.NewRequestWithContext(ctx, h.Upload.Method, h.Upload.URL, bytes.NewReader(body))
    for k, v := range h.Upload.Headers {
        req.Header.Set(k, v)
    }
    resp, err := http.DefaultClient.Do(req)
    if err != nil {
        log.Fatal(err)
    }
    resp.Body.Close()
    if resp.StatusCode != http.StatusOK {
        // Notify only once the object store accepted the body: Lake does not
        // check that the object exists.
        log.Fatalf("upload: %s", resp.Status)
    }

    // 4. Notify Lake — records the delta (carrying h.URI). No storage op here.
    if err := client.WriteNotify(ctx, h); err != nil {
        log.Fatal(err)
    }

    list := client.List(ctx, "users")
    jsonStr, _ := lake.ReadString(ctx, list)
    fmt.Printf("Data: %s\n", jsonStr)
}
```

### Read caching (recommended)

**Object storage holds every body — deltas *and* snapshots; the cache layer covers
only the snapshot.** That asymmetry is the whole performance balance: caching follows
read-frequency, not object count. The snapshot is read on every catalog read (cache
it once, win every read), while a delta is read only until the next snapshot absorbs
it — so caching it rarely repays the footprint.

The resolver is wrapped in `cached.Resolver`, and Lake passes the object **Kind**,
so the policy decides per class: snapshot `Get`s are read-through and snapshot
`Put`s write-through; deltas pass straight to object storage.

- **Cache snapshots (`kind == storage.Snap`).** A snapshot is read on *every*
  catalog read, and write-through means a freshly-saved one is already warm — the
  one cache that always pays off.
- **Skip deltas (return `nil`).** A delta is read only until the next snapshot
  absorbs it, then never again — rarely worth caching. (They're also
  client-uploaded via presign, so they could only ever be read-through cached,
  never write-through warmed.) For genuinely hot re-reads, hand `storage.Delta`
  a short-TTL `cached.NewRedisCache` instead; the directory cache is for
  snapshots only.

Because routing is by Kind, **snapshots and deltas may share one bucket** — no path
inspection, no bucket split. Separate buckets stay tidier for independent
lifecycle/TTL, but they're no longer required to cache correctly.

Two caches ship, and which one a deployment uses is the program's choice:

- **`file.NewCache`, a local directory — the default in these examples.** No
  extra service and nothing held in memory. Each instance keeps its own, so a
  snapshot is fetched from the bucket once per instance. See **Storage** for
  how it trims itself and how to sweep it.
- **`cached.NewRedisCache`, a Redis shared by every instance.** A snapshot
  fetched or saved by one instance is warm for all of them, at the price of
  whole documents held in memory. It must be a **separate, ephemeral Redis**
  (`maxmemory-policy allkeys-lru`, no persistence) — never the index Redis,
  because a Redis instance's eviction policy is server-wide and the
  authoritative index must not be evicted.

The full wiring and the Redis policy table are in **Configuration** below.

## 📚 API Reference

### Client creation

```go
func New(rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client
```

| Argument | Description |
|----------|-------------|
| `rdb` | The authoritative **index** Redis (must persist) |
| `resolve` | The single storage-injection point: `func(kind storage.Kind, provider, bucket string) (storage.Storage, error)` |

| Option | Description |
|--------|-------------|
| `WithSnapTarget(provider, bucket)` | Where Lake writes auto-generated snapshots. Omit — or pass both empty — → no auto-snapshotting (reads replay all deltas) |
| `WithSnapMinDeltas(n)` | Snapshot only once `n` deltas have accumulated past the current snap (default 1). Each snapshot uploads the whole document, so on a large, frequently written catalog the default turns every write into a full-document upload; `n` trades that for replaying up to `n-1` deltas per read |
| `WithSampleCacheRedis(rdb)` | Route the Sampler memo hashes (`lake3:m:*`) to a separate, evictable Redis |
| `(*Client) Use(handler EventHandler)` | Register an event handler (safe on a live Client; copy-on-write) |

A Client has no background goroutines and nothing to close. `New` panics on a
nil `rdb` or nil `resolve`; option constructors panic on invalid input
(`WithSnapTarget` on an ambiguous provider/bucket, `WithSnapMinDeltas(0)`,
`WithSampleCacheRedis(nil)`), and so does `Use(nil)` — all programmer errors,
caught where they are made.

**One Redis DB holds one Lake.** Every key Lake writes starts with the fixed
prefix `lake3`; there is no per-deployment prefix. Two deployments (test and
production, two products) therefore use separate Redis DBs or instances — for
the index and for the sample cache alike.

**Several Lakes may share a bucket only if their catalog names never
collide.** An object path is the catalog name as it is, so two Lakes writing
the same name would share a folder and overwrite each other's snapshot
objects. Keeping the names apart — a leading segment per Lake, say — is the
caller's job.

> **Redis compatibility**: developed and tested against Redis 7.x. The notify
> script calls `TIME` before writing, which relies on effect-based script
> replication — the default since Redis 5.0 and the only mode since 7.0.
> Scripts are dispatched by `EVALSHA` with a full-body `EVAL` fallback on a
> cold script cache, so only the `EVAL` permission is strictly required.
> **Redis Cluster is not supported** for the index: the scripts operate on
> keys that hash to different slots (the deployment-wide snap hash plus the
> per-catalog delta zset and allocator), which cluster's one-slot-per-script
> rule rejects.
> Use a standalone / primary-replica (Sentinel) index Redis; the cache tier
> (`storage/cached`) has no such constraint.

### Storage

Lake core is storage-agnostic — it never imports a cloud SDK. You provide a
**Resolver** that maps a `(kind, provider, bucket)` to a bucket-scoped
`storage.Storage` — `kind` (Delta or Snap) lets you route the two object classes
differently. Ready-made backends ship as optional subpackages you use *inside*
your resolver:

| Package | Constructor | Presign | Delete |
|---------|-------------|---------|--------|
| `storage/oss` | `oss.New(oss.Config{...}) → (*Client).Bucket(name)` | ✅ | ✅ |
| `storage/file` | `file.New(root) → (*Store).Bucket(name)`; `file.NewCache(root, window)` as a snapshot cache | ❌ (snapshots) | ✅ |
| `storage/mem` | `mem.New() → (*Store).Bucket(name)` | ❌ (tests) | ✅ |

```go
type Storage interface {
    // path is the object key within the bucket: the catalog name, "/", a file name.
    Get(ctx context.Context, path string) ([]byte, error)
    Put(ctx context.Context, path string, data []byte) error
}
type Presigner interface { // optional; OSS-class only
    PresignPut(ctx context.Context, path string, opts PresignOptions) (PresignedUpload, error)
}
type Deleter interface { // optional; used only by Collect
    // nil when the object is deleted or was not there; an error for anything else
    Delete(ctx context.Context, path string) error
}
type Kind uint8 // Delta | Snap — which object class is being resolved
type Resolver func(kind Kind, provider, bucket string) (Storage, error)
```

A `Client` memoises the resolved `Storage` per `(kind, provider, bucket)` on
the read path, but `NewWriteHandle` calls the resolver for every handle it
mints, possibly concurrently. So keep the resolver cheap and concurrency-safe:
build SDK clients once outside the closure and only look them up inside (the
bundled backends and `cached.Resolver` all work this way); routing by
credential / endpoint / account lives in the closure.

`oss.Config.Endpoint` is a region shorthand (`oss-cn-hangzhou`), a full host
or a full URL. With the shorthand, `Internal: true` selects the region's
internal endpoint, and inside Alibaba Cloud Function Compute the backend
selects it on its own, when the `FC_REGION` environment variable names the
endpoint's region. The presigned upload URLs then carry the internal host as
well: if uploads come from outside that region's network, spell the public
host out (`oss-cn-hangzhou.aliyuncs.com`), which is used exactly as written.

`storage/file` keeps objects in a directory tree — a local disk, a NAS mount,
JuiceFS — and offers the tree in two roles.

**As a cache in front of a bucket.** Snapshots stay in the object store, which
remains the place of record, and a directory answers the reads. This is the
role for a local disk:

```go
dirCache := lakefile.NewCache("/var/cache/lake", 5*time.Minute) // lakefile ".../storage/file"
resolve := cached.Resolver(backends, func(kind storage.Kind, provider, bucket string) cached.Cache {
    if kind == storage.Snap {
        return dirCache // a file at /var/cache/lake/<provider>/<bucket>/<catalog>/<stop>.snap
    }
    return nil
})
```

It goes wherever a `cached.NewRedisCache` would; which of the two a deployment
uses is the program's choice. It is a cache for snapshots, and it is trimmed
the way snapshots are used:

- A snapshot never changes, and it stays a catalog's current one until a
  newer one is saved, however long that takes. So nothing expires with age:
  an entry that is there is served.
- Only the newest snapshots of a catalog are ever read. Each directory keeps
  a window of its own history: the snapshots whose stop — the `{ts}` of the
  tsSeq in their file names — lies within the given time before its newest
  snapshot's. When an entry is written, the snapshots from before that are
  deleted. The window is measured on the catalog's own timeline, not on the
  clock: a catalog snapshotted once a day keeps its latest snapshot, one
  snapshotted every second keeps five minutes of them. It is how long a
  reader may take between listing a catalog and fetching the snapshot it was
  pointed at and still find it in the cache. A window below one second
  means the default, five minutes. Its cost is disk — every snapshot saved
  in that span stays — so give a catalog that is snapshotted many times a
  second a shorter one.
- `dirCache.Sweep(ctx, 7*24*time.Hour)` clears the whole tree of files whose
  modification time is older than that. It is the fallback for what trimming
  cannot reach: a catalog nobody writes to any more. Nothing in Lake runs in
  the background, so the program calls it when it suits, for example
  nightly. It returns the number of files removed and the bytes that remain;
  one walk over 100,000 files took about a second on a local SSD.
- A file that is still being read survives the sweep. On a hit, the cache
  compares the file's modification time with the present, and if the two
  are more than an hour apart it sets the modification time to now. A file
  in use therefore never looks more than about an hour old, and
  `Sweep(ctx, age)` removes what has not been *read* for `age` less that
  hour, rather than what was *written* that long ago: a catalog that is
  read every day but written once a year keeps its cached snapshot. Give
  `Sweep` an age well above the hour — a day, a week.

  The hour is a threshold, not a timer: it is what limits the cost to one
  small write per file per hour, however often the file is read, instead of
  a write on every read. The modification time is used rather than the
  filesystem's own access time because access times depend on how the disk
  is mounted — `noatime` turns them off, the usual `relatime` updates them
  about once a day — and are read differently on every operating system.

Any file of the cache may vanish at any moment without harm: a missing or
unreadable entry is a miss, answered from the bucket, and a failed write is
ignored. A full disk or a sweep beside live readers therefore costs reads of
the bucket, never an error.

A cache must also never answer with the wrong bytes, so each file is the
snapshot as it is followed by four bytes it has to agree with: a CRC-32C over
the entry's name and the content. A file that does not check out is a miss
too.
That covers a file cut short by a crash, one damaged later, and — on a
filesystem that does not tell `Users` from `users`, the default on macOS and
Windows — a file that belongs to the other catalog. The check costs about
0.1 ms per megabyte on a hit; in exchange cache writes are not flushed to
disk, which made them about ten times faster.

**As a storage backend**, at `root/bucket/path`. A filesystem cannot presign
an upload, so it holds what Lake itself writes, the snapshots, and never the
deltas:

```go
files := lakefile.New("/mnt/lake")
// in the resolver:  case "file": return files.Bucket(bucket), nil
client := lake.New(rdb, resolve, lake.WithSnapTarget("file", "snaps"))
// a snapshot is /mnt/lake/snaps/<catalog>/<stop>.snap
```

Every process that reads a catalog must then see the same tree. The root may
be mounted at a different place on each machine: a recorded URI
(`file://snaps/<catalog>/<stop>.snap`) names the bucket and the path only.
A snapshot is written to a temporary file, flushed, and renamed into place,
so a reader never sees part of one. Snapshots are what is left of a catalog
when the index is lost (see **Limitations**), so use this role only on a
filesystem as durable as the object store; on a local disk, prefer the cache.

As a backend the filesystem must be case-sensitive, as catalog names are:
there a file is the place of record and has nothing to check it against. The
cache has no such requirement.

`storage/cached` is a decorator, not a backend: `cached.Wrap(namespace, backend, cache)`
adds read-through (Get) and write-through (Put) caching to any `Storage`, and
`cached.Resolver(inner, policy)` applies a cache chosen by `policy(kind, provider, bucket)`
across a whole resolver — so a one-line `if kind == storage.Snap` caches snapshots
and skips deltas. A snapshot save warms the cache so the next read skips a cold
object-store fetch — see **Configuration** below.

### Write — three-step direct upload

Client bytes never traverse the Lake process. The write target (provider +
bucket) is chosen **per write** and recorded in the delta. Starting a write
needs no Client and no Redis: `NewWriteHandle` resolves `(Provider, Bucket)`
through the same `Resolver` reads use and makes one presign call, so an API
server, a gateway or a batch job that holds the storage credentials mints
handles, and only `WriteNotify` touches the index. Because both the recorded
URI and the upload URL come from the same `(Provider, Bucket)`, they cannot
name different places.

| Function | Description |
|----------|-------------|
| `NewWriteHandle(ctx, WriteRequest, resolve, opts...) (*WriteHandle, error)` | Reserve a UUID, derive the object path, presign a PUT against `resolve(Delta, Provider, Bucket)` (which must implement `storage.Presigner`). **No Redis op, no Client.** |
| (caller's HTTP PUT) | The caller uploads the body itself to `handle.Upload.URL` with `handle.Upload.Method` and every `handle.Upload.Headers` entry verbatim. Lake never performs the upload. |
| `(*Client) WriteNotify(ctx, *WriteHandle) error` | Allocate the tsSeq and atomically record the delta (carrying `handle.URI`). **No storage op.** A handle is committed once, for as long as its entry is in the log — safe to retry |

```go
type WriteRequest struct {
    Catalog   string    `json:"catalog"`
    Path      string    `json:"path"`      // "/" means root
    MergeType MergeType `json:"mergeType"` // 1=Replace, 2=RFC7396
    Provider  string    `json:"provider"`  // storage provider, e.g. "oss"
    Bucket    string    `json:"bucket"`    // target bucket
}

type WriteHandle struct {
    Catalog   string    `json:"catalog"`
    Path      string    `json:"path"`
    MergeType MergeType `json:"mergeType"`
    URI       string    `json:"uri"` // provider://bucket/key — recorded in the delta

    // The presigned PUT the caller performs itself. Ignored by WriteNotify,
    // so a client may drop it when it notifies.
    Upload storage.PresignedUpload `json:"upload,omitzero"` // {url, method, headers}
}
```

**Options**: `WithUploadTTL(d)`, `WithUploadContentType(ct)`.

#### Minting handles where there is no Client

`NewWriteHandle` takes a `storage.Resolver`, not a `Client`, so the process
that issues handles can be a different one from the process that owns the
index. A typical split: an API server that holds the object-store credentials
mints handles for browsers or mobile apps; the clients upload directly; a
notify service with the index Redis commits them. The two processes share
only the resolver's `(provider, bucket)` naming. Who may call either endpoint
(a JWT, a session cookie, an API key) is the HTTP layer's job, not Lake's.

```go
// Issuing side — object-store credentials, no Redis, no lake.Client.
oss, _ := lakeoss.New(lakeoss.Config{Endpoint: "oss-cn-hangzhou", AccessKey: ak, SecretKey: sk})
resolve := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
    if provider != "oss" {
        return nil, fmt.Errorf("unknown provider %q", provider)
    }
    return oss.Bucket(bucket), nil // cheap: the OSS client caches bucket handles
}
http.HandleFunc("POST /write/begin", func(w http.ResponseWriter, r *http.Request) {
    var req lake.WriteRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        http.Error(w, err.Error(), http.StatusBadRequest)
        return
    }
    h, err := lake.NewWriteHandle(r.Context(), req, resolve)
    if err != nil {
        http.Error(w, err.Error(), http.StatusBadRequest) // validation / unknown bucket / no presign
        return
    }
    json.NewEncoder(w).Encode(h) // the client PUTs to h.Upload.URL with h.Upload.Headers
})
```

```go
// Notify side — index Redis and the SAME resolver, no presigning.
client := lake.New(rdb, resolve)

http.HandleFunc("POST /write/notify", func(w http.ResponseWriter, r *http.Request) {
    var h lake.WriteHandle
    if err := json.NewDecoder(r.Body).Decode(&h); err != nil {
        http.Error(w, err.Error(), http.StatusBadRequest)
        return
    }
    if err := client.WriteNotify(r.Context(), &h); err != nil { // idempotent: safe for the client to retry
        http.Error(w, err.Error(), http.StatusBadRequest)
        return
    }
    w.WriteHeader(http.StatusNoContent)
})
```

Three things make the split safe. The handle is untrusted on the notify side:
its URI must name a delta object of its own `Catalog` (the catalog name, `/`,
a well-formed UUID, `.dat`), so it can only ever commit a delta into the
catalog it was issued for. The resolver is
the single definition of what `(provider, bucket)` means, so the URI the
issuing side records and the backend the notify side's readers fetch from can
never disagree. And the resolver is called once per handle, possibly
concurrently, so it must stay cheap: build SDK clients outside the closure, as
above. Lake does not authenticate callers: the presigned URL is the object
store's own credential for the upload, and whether a caller may begin or
notify a write is decided by whatever guards the two endpoints. Lake carries
no approval token between them, so the notify endpoint must authorize the
handle's `Catalog`, `Path`, `MergeType` and the provider and bucket named in
its `URI` exactly as the begin endpoint did — a client can edit all of them
between the two calls, and `WriteNotify` commits what it is given. A Resolver
that returns an error for every bucket it does not serve is the simplest such
check.

**Handle integrity**: handles round-trip through clients Lake does not trust,
so `WriteNotify` checks that the URI's object path is a delta path of the
handle's own `Catalog` — the catalog name, `/`, a 32-hex UUID, `.dat`. The
provider, bucket, key and UUID live only in the URI, so there is no separate
field that could disagree with it, and a tampered handle can never point one
catalog's index at another catalog's objects or at anything that is not a
delta. That is a data
integrity check, not authentication: who may mint or notify handles for a
catalog is decided at the HTTP layer in front of Lake.

`Provider` / `Bucket` must be ASCII `[a-zA-Z0-9][a-zA-Z0-9._-]*`, at most 128
bytes — Lake's own backend-agnostic sanity bound (both parts are recorded in
every delta's URI). Real
object stores impose tighter rules of their own (an OSS bucket name: 63 chars),
surfaced by the backend itself. They are embedded in the recorded URI, so `/`
`:` `|` are rejected by `NewWriteHandle` (an ambiguous name would make the URI parse
back to a different object), and WriteNotify re-checks the parsed parts of the
handle's URI (the handle is untrusted input).

> **Presign capability**: `NewWriteHandle` requires the resolved storage to
> implement `storage.Presigner`. OSS supports it; the memory backend returns
> `lake.ErrPresignNotSupported`.
>
> **Create-once uploads**: the OSS URL is signed with `x-oss-forbid-overwrite`,
> so the object can be created exactly once — a second PUT during the URL's
> lifetime cannot rewrite the body of a delta the index already references. A
> client whose upload *retry* gets `409 FileAlreadyExists` should treat it as
> success and proceed to `WriteNotify`.
>
> **Bodies are stored RAW** — for at-rest encryption use OSS SSE; compress
> client-side if you want it.
>
> **Upload size is not bounded by Lake.** An OSS presigned PUT cannot carry a
> max-length constraint, so enforce any size limit at the deployment layer
> (bucket policy / quota) or in your client before the PUT.

**MergeType constants**:

```go
lake.MergeTypeUnknown  // = 0: placeholder for "not set"; a write with it is rejected
lake.MergeTypeReplace  // = 1: simple field replacement
lake.MergeTypeRFC7396  // = 2: RFC 7396 JSON Merge Patch (null removes)
```

The numbers are stored with every write, so they never change; a new type
takes the next number.

### Read

| Function | Description |
|----------|-------------|
| `(*Client) List(ctx, catalog) *ListResult` | Snapshot info + delta index, read atomically in 1 Lua call |
| `(*Client) BatchList(ctx, catalogs) map[string]*ListResult` | The same for N catalogs in 1 pipelined round-trip |
| `ReadBytes / ReadString / ReadMap(ctx, *ListResult)` | Merged document as bytes / string / map |
| `Read[T any](ctx, *ListResult) (*T, error)` | Generic typed read |

A `ListResult` exposes `LatestSnap`, `Entries` and `Err`, plus two
accessors: `Exist()` (any persisted state) and `LastUpdated()` (the score of
the newest delta, else the snap stop, else 0 — its whole part is that
change's Unix time in seconds). The tsSeq behind `LastUpdated()` identifies
the state a list observed, and it is what a `Sampler` records for every
catalog a cached value was computed from.

```go
list := client.List(ctx, "users")
if list.Err != nil {
    return list.Err
}
jsonStr, err := lake.ReadString(ctx, list)
profile, err := lake.Read[UserProfile](ctx, list)
```

A `Read*` call takes the `ListResult` through four steps:

1. **Fetch.** The snapshot (`resolve(Snap, …).Get`) and the delta
   bodies (`resolve(Delta, …).Get`, at most 10 in flight) load concurrently;
   the first delta that fails cancels the delta fetches still to come. A
   0-byte object is an error naming the delta's tsSeq (the client uploaded
   nothing — unblock with `RemoveDelta`).
   The fetches run on goroutines of Lake's own, so a panic in a Resolver or a
   backend is returned as the read's error instead of ending the process.
2. **Memoise.** Fetched delta bodies are kept on the `ListResult`, so reading
   the same `ListResult` again fetches no delta twice. The snapshot body is
   not kept: each `Read*` call fetches it again (from cache when the policy
   caches `Snap`). Because of that write-back a `ListResult` is not safe for
   concurrent `Read*` calls; a `Sampler` hands every loader run copies of its
   own.
3. **Merge** in score order, `Replace` then `RFC 7396` as recorded. The result
   never aliases a cached body, so callers may mutate it.
4. **Snapshot.** With `WithSnapTarget` set and at least `WithSnapMinDeltas`
   entries past the current snap, the merged document is handed to a detached
   goroutine (at most one per catalog in flight, bounded to 5 minutes) that
   uploads it and records it in the index, provided the write it stops at
   is still in the catalog's log. The recorded snapshot with the latest stop
   is the one reads use. Reads never wait for the save.

### Sample (computed, cached)

A `Sampler` derives a value from one or more catalogs and caches it. It is
three things, fixed at construction:

- an **indicator** — the name of the computation (same charset as a catalog);
- a **names** function — for a key, the catalogs the value is computed from;
- a **loader** — computes the value from the listings of exactly those
  catalogs.

| API | Description |
|-----|-------------|
| `NewSampler(indicator, names, loader) *Sampler[K, T]` | Build a reusable sampler. No options |
| `(*Sampler[K, T]) Sample(ctx, *Client, key K) (T, error)` | One key: one pipelined listing of its catalogs + 1 `HMGET`; the loader only on a miss |
| `(*Sampler[K, T]) Batch(ctx, *Client, keys []K) map[K]*SampleResult[T]` | Many keys: still one listing round-trip (a catalog shared by several keys is listed once) + 1 `HMGET`; loaders run 10 at a time, for the misses only; errors are per key |

The key type `K` is a `string` or a fixed-length `[2]string`, `[3]string` or
`[4]string`. The length is part of the type, so a sampler declared for a
`(tenant, company)` pair cannot be called with three strings, and `Batch`
returns its results keyed by the same value. Each element of a tuple is one
name segment:

- it cannot be empty — an array literal that is one element short still
  compiles, with `""` in the missing slot;
- it cannot contain `/` — joined into a catalog name, `{"a/b", "c"}` and
  `{"a", "b", "c"}` would be the same thing under two keys.

A plain `string` key has no such structure and may be a whole catalog name,
`/` included.

```go
// A risk score per (tenant, company), computed from the tenant's own
// document and one that every tenant shares. The naming is this
// application's convention — Lake only sees catalog names.
var risk = lake.NewSampler("risk",
    func(k [2]string) []string { // k = {tenant, company}
        return []string{
            k[0] + "/" + k[1] + "/orders",  // the tenant's own data
            "_common/" + k[1] + "/profile", // shared by every tenant
        }
    },
    func(ctx context.Context, k [2]string, in []*lake.ListResult) (Risk, error) {
        orders, err := lake.ReadMap(ctx, in[0]) // in[i] lists the i-th name
        if err != nil {
            return Risk{}, err
        }
        profile, err := lake.ReadMap(ctx, in[1])
        if err != nil {
            return Risk{}, err
        }
        return score(orders, profile), nil
    })

r, err := risk.Sample(ctx, client, [2]string{"acme", "c42"})

// Many keys at once; "_common/c42/profile" is listed once for both.
out := risk.Batch(ctx, client, [][2]string{{"acme", "c42"}, {"globex", "c42"}})
for key, res := range out {
    fmt.Println(key, res.Value, res.Err)
}
```

**The refresh rule is one sentence**: a cached value is served only while
every catalog its key reads is unchanged — no write, no `RemoveDelta`, no
`DeleteCatalog` since it was computed. Above, a write to
`_common/c42/profile` recomputes every tenant's score for that company on its
next read; a write to `acme/c42/orders` recomputes only acme's. A snapshot
absorbing the deltas changes nothing. There is no time-based expiry and no
custom predicate, so **the loader must depend on nothing but its inputs** — a
loader that also reads a database or the clock keeps serving its first answer.

- **Where it lives.** One Redis hash per indicator, `lake3:m:<indicator>`,
  one field per key (the key as JSON: `"c42"`, `["acme","c42"]`). The value
  records the version of every input next to the data. The hash may live on
  a separate, evictable Redis (`WithSampleCacheRedis`); if that Redis is
  unreachable, or has evicted the hash, the loader simply runs.
- **Errors.** A loader error is returned as it is and never cached; a listing
  error names the input that failed. A loader that panics is reported the
  same way, as that key's error: loaders run on goroutines of Lake's own,
  where your `recover` could not reach them. Nothing substitutes a default
  value.
- **Shared runs.** Concurrent callers of one key at one version share one
  loader run, which gets the first caller's `ctx`. Each caller is still bound
  by its own `ctx` only: one whose context ends stops waiting, and if the
  first caller's context ends, another caller runs the loader itself.
- **No invalidation call.** When the loader's logic changes, the cached
  values are wrong and Lake cannot know. Delete the hash
  (`DEL lake3:m:risk`) or give the sampler a new indicator (`"risk-v2"`).
  Changing what the names function returns needs neither: the names are part
  of the recorded version.
- **No sweep.** Fields are never removed; a key nobody asks for any more
  keeps its last value until the hash is deleted or evicted.

### Backup

| Function | Description |
|----------|-------------|
| `(*Client) IterateSnaps(ctx, fn) error` | Stream each catalog's live snapshot as `(catalog, snap)`; stop when `fn` returns false |

`IterateSnaps` is the single enumeration primitive. Each `snap.URI` is a
complete object locator, so backup tooling can copy snapshots straight to an
archive. Accumulate a map inside `fn` if you want the whole set; Lake
intentionally bundles no map helper and no archive step — that belongs in a
caller-side `cmd`, not the core library.

No key lists the catalogs, so `IterateSnaps` finds them by walking the Redis
keyspace with `SCAN`, a thousand keys per call. Nothing stalls Redis, but the
whole walk costs in proportion to every key of the database, not to the
catalogs; and while Redis rehashes, a catalog can be yielded twice.

```go
err := client.IterateSnaps(ctx, func(catalog string, snap lake.SnapInfo) bool {
    return copyToArchive(ctx, snap.URI) == nil // stop on first failure
})
```

### Operations

| Function | Description |
|----------|-------------|
| `(*Client) RemoveDelta(ctx, catalog, tsSeq) (bool, error)` | Remove one poison delta from the index (the body object stays). The **only** correct way to unblock a catalog wedged by an unappliable body |
| `(*Client) DeleteCatalog(ctx, catalog) (bool, error)` | Drop a catalog from the index — its delta log and snapshot records; objects and cached samples stay. Returns whether it existed |
| `(*Client) Collectable(ctx, catalog, keep) (*Collectable, error)` | List what the catalog no longer needs — the deltas and snapshots that lie before the newest `keep.Snaps` snapshots and are older than `keep.Days` days — and delete nothing. See *Lake deletes only when you call Collect* |
| `(*Client) Collect(ctx, catalog, keep) (Collected, error)` | Delete what `Collectable` lists: each object first, its index entry after and only if the delete succeeded (an object that is already gone counts). The only call that deletes from object storage |

`RemoveDelta` takes the `tsSeq` string verbatim from the merge error
(`merge failed (path=… tsSeq=1700000000_42 …)`). It is destructive — the
removed write disappears from every future read.

It is made for the delta that fails every read, and there it is exact: while
a delta fails every read, no snapshot and no cached sample can hold it. It
is not a way to take back a write that reads fine:

- a snapshot that has absorbed the write keeps it;
- when the write is not the catalog's newest, a read in flight that listed
  it can still save a snapshot with it, and a sample computed with it is
  served until the catalog's next write. Nothing marks the catalog as
  changed: a catalog's state is identified by its newest tsSeq alone.

Removing the newest write is exact: a snapshot is recorded only if the write
it stops at is still in the log, and the samples see a different newest
tsSeq.

`DeleteCatalog` drops the delta log and the snapshot records in one step.
A read in flight cannot bring the catalog back through a late snapshot save,
for the same reason: the write its snapshot stops at is gone. The catalog may
be written again immediately from an empty document. Its tsSeq allocator is
left in place, so the new writes get tsSeqs later than any from before the
delete, and nothing computed from the deleted state is taken for the new.

## 📖 Core Concepts

### Path format (the JSON field path)

- Must start with `/`; must not end with `/`
- Each segment is `[a-zA-Z_$][a-zA-Z0-9_$]*` — starts with a letter / `_` /
  `$`, no leading digit, no `.` (so `/` is the only separator and a path maps
  to a gjson path with nothing to escape)
- `/` alone means the whole document
- At most 512 bytes (it is recorded verbatim in every delta's index entry)
- Reads apply the same rules to the paths recorded in the index: an entry
  whose path breaks them (over the cap, or a dotted segment recorded before
  dots were forbidden) fails that catalog's `List`. The error quotes the
  entry, tsSeq included, so it can be removed with `RemoveDelta`

### Catalog names

A catalog name is one or more segments joined by a single `/`:

- a segment is made of ASCII letters, digits, `_` and `-`, and starts with
  a letter, a digit or `_`;
- it may carry one `.` in front, to set a name apart: `.common`, `.system`;
- there is no `.` anywhere else, so `.` and `..` are not segments and no
  segment has a file extension (`a.b`, `x.data`, `report.pdf` are refused);
- the whole name is at most 128 bytes;
- names are case-sensitive: `Users` and `users` are two catalogs.

As a pattern: `\.?[a-zA-Z0-9_][a-zA-Z0-9_-]*` per segment. The charset needs
no escaping in a Redis key or in an object path, so the name is used in both
exactly as written. Sample indicators follow the same rules.

A segment cannot look like a file because the files Lake keeps in a catalog's
folder sit beside the folders of the catalogs below it
(`users/1700000000_5.snap` beside `users/orders/`), and on a filesystem one
path cannot be a file and a folder at once. Every file Lake writes has a name
before its extension, so a segment such as `.common` can never be one of them.
The dot in front means nothing to Lake: like every other part of a name, it
is the application's convention.

Segments mean whatever the application decides; Lake compares whole names and
nothing else. A common layout is `tenant/entity/field` — `acme/c42/orders`,
`_common/c42/profile` — which splits one entity's data across catalogs that
are written, snapshotted and sampled independently. There is no relation
between `a` and `a/b`, and no call that lists names by prefix.

### Storage URI

Each delta records where its body lives as `provider://bucket/path`, a complete
and portable object locator (`ossutil cp oss://bucket/path .` just works). The
object path is the catalog name followed by one file name:

```
{catalog}/{uuid}.dat               # delta
{catalog}/{stopTsSeq}.snap         # snapshot
```

Nothing is hashed or encoded, so a bucket can be browsed by catalog. Reads
never derive a path: they fetch the URI the index entry names.

### Three-step direct upload

```
NewWriteHandle: UUID v4 → object path → resolve(provider, bucket).PresignPut(path)  (NO Redis op, NO Client)
(the caller PUTs the body to handle.Upload.URL)
WriteNotify: Lua → already in the log? (a replay returns the entry's tsSeq) → monotonic tsSeq alloc; ZADD [mergeType, path, uri] at that score  (NO storage op)
```

Because tsSeq is allocated only at notify (after the upload), a slow or aborted
upload never appears in the index — nothing to wait for, nothing to roll back.
An aborted write leaves at most one orphaned object.

## 🏗️ Architecture

### Redis index

```
lake3:d:{catalog}    ZSet  # delta — per-catalog change log
  score  = timestamp + seqid/1e6        (e.g. 1700000000.000123): the write's tsSeq
  member = [mergeType, path, uri]       (JSON array; written by the notify Lua via cjson)
  The member holds what the handle carries and not the tsSeq, so a handle
  notified again builds the same member: finding it in the log is how a
  retry is recognised, and no other record of a write is kept.

lake3:s:{catalog}    ZSet  # snap — every snapshot saved for the catalog
  score  = that of the stop tsSeq       (the same number as the delta it stops at)
  member = uri                          (the snapshot object, nothing else)
  The member with the highest score is the live snapshot, the one reads use.
  The others are superseded and stay until Collect deletes their objects.
  A member that is not a provider://bucket/path fails the read of its catalog.

lake3:m:{indicator}  Hash  # sample (memo) — per-indicator, field = the sample key as JSON
  value  = {"v": version, "d": data}
  version = "{catalog}@{newest tsSeq}" of every input, comma-joined

lake3:seq:{catalog}  String  # tsSeq allocator — last issued "ts_seq" (7-day TTL)
  Notify floors each allocation by this pair, the snap stop, and the newest
  delta, so a backwards Redis clock step (failover, NTP) can never mint a
  duplicate tsSeq or a write that sorts below the snapshot bound.
  DeleteCatalog leaves this key in place: a catalog written again continues
  from it, so no tsSeq of a catalog is ever issued twice.
```

The `lake3` prefix is fixed, which is why one Redis DB holds one Lake.

### Read flow

```
List          ── 1× Lua call (live snapshot + deltas after it, atomically)
   ├── load snapshot   (resolve(Snap, …).Get — cached when the policy caches Snap)
   ├── load deltas × N (resolve(Delta, …).Get, 10 workers)
   ↓
merge.Merge   (CPU-bound, in-process)
   ├── return merged document
   └── async (if WithSnapTarget and ≥ WithSnapMinDeltas new deltas): Put new snapshot
```

## ⚙️ Configuration

Everything is explicit at `New`; there is no Redis-side `lake.setting` and no
global state. Lake core owns only the **index Redis** (durable, must persist);
read-path caching is opt-in and composed into your resolver with `storage/cached`:

```go
// Build each cache ONCE and share the instance — don't construct a cache
// inside the policy. `backends` is the bare resolver from Quick Start; `resolve`
// is what you pass to lake.New. A snapshot Put warms the cache (write-through),
// so the next read skips a cold object-store GET. Routing is by Kind, not bucket.
snapCache := lakefile.NewCache("/var/cache/lake", 5*time.Minute) // snapshots, in a local directory

resolve := cached.Resolver(backends, func(kind storage.Kind, provider, bucket string) cached.Cache {
    if kind == storage.Snap {
        return snapCache // read on every read — always worth caching
    }
    return nil // deltas are short-lived: read straight from object storage
})

cacheRDB := redis.NewClient(&redis.Options{Addr: "cache-redis:6379"}) // ephemeral, LRU
client := lake.New(
    redis.NewClient(&redis.Options{Addr: "main-redis:6379"}), // index (durable)
    resolve,
    lake.WithSnapTarget("oss", "my-bucket"),
    lake.WithSampleCacheRedis(cacheRDB), // optional: the sample memo on an evictable Redis
)

// Lake starts no timers. Once a day, drop the cache files nothing has read
// for a week; removed and remaining are worth logging.
go func() {
    for range time.Tick(24 * time.Hour) {
        removed, remaining, err := snapCache.Sweep(context.Background(), 7*24*time.Hour)
        log.Printf("lake cache sweep: removed=%d remaining=%dB err=%v", removed, remaining, err)
    }
}()
```

To share one snapshot cache between instances, return a
`cached.NewRedisCache(cacheRDB, 2*time.Hour)` for `storage.Snap` instead of the
directory; a `cached.NewRedisCache(cacheRDB, time.Minute)` for `storage.Delta`
caches deltas too, which only pays off when the same catalog is re-read many
times before a snapshot absorbs them.

Cache keys are namespaced by `provider/bucket` and nothing else: two
deployments sharing one cache — a cache Redis or a cache directory — whose
resolvers map the same logical `(provider, bucket)` to *different* physical
buckets would read each other's bytes. Give such deployments separate cache
instances / DBs / directories, or distinct names.
The sample memo is keyed by indicator alone, so two Lakes never share a
sample-cache DB.

Everything in the cache Redis — the sample memo (`WithSampleCacheRedis`), and
snapshot bytes if you cache them there — is rebuildable, so
`maxmemory-policy allkeys-lru` plus per-key TTL evicts it safely; only the
index Redis must persist. (Snapshot bytes are one TTL'd string per object,
evicted per-key; the sample memo is one Hash per indicator, so LRU drops a
whole indicator at once — both just recompute on the next read.)

| Property | Index Redis | Cache Redis |
|----------|-------------|-------------|
| Persistence | ✅ AOF + RDB | ❌ Disabled |
| Eviction | ❌ None | ✅ `allkeys-lru` |
| Max data loss | 1 second | All (OK — rebuildable) |

## 🔍 Event Middleware

```go
client.Use(func(catalog, event string, attrs map[string]any) {
    log.Printf("[lake] %s %s %v", catalog, event, attrs)
})
```

| Event | Attrs |
|-------|-------|
| `List` / `BatchList` | — |
| `Read` | — (every `Read*` call, before bodies are fetched) |
| `WriteNotify` | `path`, `uri` |
| `Sample` | `indicator`, `key` — once per key, from `Sample` and `Batch` alike. The event's catalog is empty; the catalogs it lists fire `BatchList` |
| `SampleCacheError` | `indicator`, `key`, `op`, `err` — the memo write failed; the computed value is still returned |
| `RemoveDelta` | `tsSeq` |
| `DeleteCatalog` | — |
| `Collect` | `deltas`, `snaps`, `failed` — when a `Collect` has gone through a catalog (not for a catalog without a snapshot, which has nothing to consider) |
| `SnapshotError` | `stop`, `err` — the async snapshot save failed (it is otherwise invisible: reads never wait for it) |

Events fire at operation **start** (before validation / Redis I/O), so
handlers observe every attempt; `SampleCacheError` / `SnapshotError` fire when
the corresponding failure happens, and `Collect` when the pass is over, with
what it did.

> For distributed tracing, instrument the Redis / storage clients in your
> resolver; Lake intentionally avoids dragging in OpenTelemetry.

## 🧪 Testing

```bash
go test ./...
go test -count=1 -race ./...
```

Integration tests need a reachable Redis at `127.0.0.1:6379` — e.g.
`docker run --rm -d -p 6379:6379 redis:7-alpine` — or wherever
`LAKE_TEST_REDIS_ADDR=host:port` points. They skip gracefully when it is
absent, and they are **non-destructive** — each uses a unique key prefix and
deletes only its own keys on cleanup (never `FLUSHDB`), so it is safe to point
them at a Redis that holds other data. The one exception is opt-in: the
EVALSHA cold-cache test issues a server-wide `SCRIPT FLUSH` and only runs with
`LAKE_TEST_SCRIPT_FLUSH=1` (CI sets it against its dedicated Redis). The
notify Lua's cjson-encoded member is only exercised end-to-end with Redis
present (`TestWriteReadRoundTrip_Redis`).

## 💡 Design Philosophy

### Object storage holds the bodies; Redis owns the order

The bodies in object storage are the durable truth; Redis is the hot index that
makes them fast to read. But the index is **not** a mere cache — it owns the
*order* of writes (a body is uploaded before its tsSeq is allocated, so object
storage alone cannot reconstruct the sequence), so the index Redis must persist.
What *is* pure cache — the tsSeq allocator key aside — is the sample memo and any
`storage/cached` read-path cache: recomputed on miss, so failing to write them
never fails a user-visible operation.

### Lake is a lazily materialized view system

Put the Sampler next to the log and the shape is familiar: the **raw log** lives
in object storage, the **views** (sample values) live in Redis, and a view is
invalidated by the log's own version — for every catalog it read, the newest
tsSeq, recorded with each cached sample. So on the
paths a service actually runs, nothing touches object storage:

| Path | What it costs |
|------|---------------|
| Write commit (`WriteNotify`) | one Redis Lua call |
| Derived read (`Sample` on a hit) | one pipelined listing + `HMGET`: two Redis round-trips |
| Derived read, many keys (`Batch`) | the same two round-trips for the whole set |
| Recompute (first read after a change) | the snapshot + the deltas since it, then the loader |

Object storage is left with two jobs — holding history cheaply, and supplying
the raw material when a view is recomputed. The recompute is lazy: a catalog
nobody reads is never recomputed, which is the opposite trade-off from a
streaming materializer (Flink, Materialize) that recomputes on every write
whether or not anyone looks. The closest relative is a CouchDB view, which is
also refreshed on read and keyed by a sequence number.

Snapshots bound the recompute's I/O, not just a plain read's: `List` returns
the live snapshot and only the deltas *after* its stop, so a loader's
`ReadMap` fetches one snapshot body plus at most `WithSnapMinDeltas`-ish
deltas, never the catalog's whole history. The loader itself still runs over
the full current document (there is no incremental-update hook; carry any
running state inside `T` if a metric can be updated incrementally).

Three consequences to plan around:

- The first reader after a change pays the recompute. `Sample` single-flights
  that per process; two processes can both recompute and both `HSET` — correct,
  just redundant.
- Sample values are Redis-resident, so they are priced as memory:
  `size(T) × keys × indicators`. Route large samples to an evictable
  instance with `WithSampleCacheRedis`; that option exists for exactly this.
- Freshness is read-driven, not time-driven. Nothing recomputes until someone
  calls `Sample`; a push-style "recompute on write" belongs in your
  `WriteNotify` handler or `client.Use` middleware, not in Lake.

### A patch body is the client's responsibility

Every committed delta is replayed by `merge` on **every read** (and on each
snapshot save). `WriteNotify` does not fetch or validate the uploaded body — so
a body that cannot be applied (invalid JSON, an RFC 7396 patch that doesn't
parse) fails merge, and because the same merge gates snapshotting the failure is
sticky: every read of that catalog errors until the bad delta is removed. There
is intentionally no read-time skip/quarantine. The merge error names the
offending delta (`path`, `tsSeq`, `uri`, `catalog`); recovery is
`client.RemoveDelta(ctx, catalog, tsSeq)` — see **Operations** in the API
reference above. Keeping bodies valid before upload is the contract.

### Snapshot save failure is not user-visible

A snapshot is an optimization. If the async save fails, the next read
regenerates it. Reads never wait for a snapshot to be persisted. With no
`WithSnapTarget`, snapshotting is simply off — reads replay all deltas.

A snapshot is the *whole* document, so its cost scales with document size,
not with the number of new deltas. The default (`WithSnapMinDeltas(1)`) keeps
replay at zero for read-heavy catalogs; for a large document that is written
and read continuously, raise it so each upload absorbs several writes.

### Lake deletes only when you call Collect

There is no compaction and nothing running in the background. Every delta
entry, every delta object and every snapshot object stays where it landed
until the program calls `Collect` for a catalog; `DeleteCatalog` and
`RemoveDelta` remove index entries only. Left alone, the index and the bucket
grow with history. That is correct — reads only ever touch the live snapshot
and the deltas after it — just not free.

**What is kept.** You say it with a `lake.Keep`, and its zero value is the
default:

- `Snaps` — the catalog's newest snapshots, kept whatever their age, with
  every delta after the oldest of them. At least 1; 2 unless you say
  otherwise.
- `Days` — how far back from now nothing is collected. At least 1; 7 unless
  you say otherwise.

**What is dead** is what is in neither:

```
cut = the earlier of   the stop of the oldest snapshot kept
                       now − Days
```

- the delta entries from before the cut, and the objects they name;
- the snapshot records from before the cut, and the objects they name.

A delta is dead only when a kept snapshot holds it, so no write is ever
lost, and every kept snapshot can still be brought up to date from the
deltas after it: with two kept, losing the live snapshot's file costs a
replay, not the catalog. A catalog with fewer snapshots than `Snaps` has
nothing dead, because its deltas are then part of what is kept.

For example, with the default and a catalog nobody has written for a month:

```
snapshot S1   stop 40 days ago   dead   (not one of the two newest, older than 7 days)
snapshot S2   stop 31 days ago   kept   (one of the two newest)
snapshot S3   stop 30 days ago   kept   (the live one)
deltas before S2                 dead
deltas after S2                  kept
```

On a catalog in daily use the two newest snapshots are from today, so it is
the days that decide: everything from the last seven is kept, the
superseded snapshots too, and that is a record of how the catalog changed
over them. Days cost little; keep as many as that record is worth to you.
A catalog that is snapshotted many times an hour holds that many snapshot
objects for all of those days.

Times are the timestamps of tsSeqs — a delta's own, a snapshot's stop — and
now is the clock of Redis, which issues them. Nothing is asked of object
storage: both lists come from the index alone, so `Collectable` is cheap to
ask.

```go
keep := lake.Keep{Snaps: 2, Days: 7}                              // what lake.Keep{} means
list, err := client.Collectable(ctx, "acme/c42/orders", keep) // lists, deletes nothing
// list.Cut, list.Deltas (TsSeq, URI), list.Snaps (StopTsSeq, URI): read from Redis alone

res, err := client.Collect(ctx, "acme/c42/orders", keep) // deletes what Collectable lists
// res.Deltas, res.Snaps, res.Failed
```

**Objects first, the index after.** `Collect` deletes an object and only then
removes the index entry that names it. "The object does not exist" counts as
deleted: it is the state asked for, and what a second run after an
interrupted one finds. Any other failure — no permission, no such bucket, a
backend that cannot delete — keeps the entry in the index, is counted in
`Failed`, and makes `Collect` return an error once it has gone through the
rest. The next run tries those again.

**What Collect takes care of**

- *Live writes and the kept snapshots.* The entries are chosen in one atomic
  step together with the snapshots to keep and are removed by their exact
  content, so nothing a read still needs is touched, whatever happens to the
  catalog meanwhile.
- *Reads in flight.* A read that listed the catalog under an older snapshot
  is still fetching the deltas after it. It keeps all of them if that
  snapshot is one of the kept ones or stops inside the days kept. With two
  snapshots kept, the read that listed a catalog just before its current
  snapshot was published is covered: it listed the one before.
- *Files it has no record of.* What to delete comes from the index and from
  nowhere else. No bucket is listed, and a file the index does not name is
  never touched.

**What it needs.** Backends that can delete (`storage.Deleter`). The three
bundled backends can; on OSS the credentials need permission to delete
objects.

**What it does not take care of.** A read still fetching under a snapshot
that is neither kept nor from the days kept. With one snapshot kept, that
takes a catalog that went unread for longer than the days kept, two reads
that overlap, and a `Collect` between the first one's snapshot and the end
of the second. With two kept, it takes two such snapshots within one read.
That read fails with an error — it never returns the catalog without the
collected writes, and it saves no snapshot — and the next read succeeds.

**What it changes.** After a `Collect`, the history from before the oldest
kept snapshot exists only in the kept snapshots; it can no longer be rebuilt
by replaying deltas. Keep snapshots in storage as durable as the bodies.

**What it leaves behind**

- the body of a delta removed with `RemoveDelta`, and every object of a
  catalog removed with `DeleteCatalog`: their index entries are gone, so
  nothing names them any more;
- bodies that were uploaded and never notified;
- a snapshot object whose save was never recorded: one refused because a
  `RemoveDelta` or `DeleteCatalog` came between the read and the save, or
  one whose process stopped between the upload and the record;
- superseded snapshots from the days kept: they go when they are older
  than that and no longer among the newest.

**One hazard remains: replayed handles.** A handle is recognised as already
committed by its entry in the log. Once a `Collect` has removed that entry
and deleted the object, notifying the handle again commits a *new* entry
with the *same* URI, and that entry is a poison delta: its object is gone.
Repair it with `RemoveDelta`, and treat a replay that late — after the days
kept — as the client bug it is.

**Running it.** Lake starts no timers. A nightly pass over every catalog that
has a snapshot:

```go
_ = client.IterateSnaps(ctx, func(catalog string, _ lake.SnapInfo) bool {
    res, err := client.Collect(ctx, catalog, lake.Keep{}) // two snapshots, seven days
    if err != nil || res.Deltas+res.Snaps > 0 {
        log.Printf("lake collect %s: %+v err=%v", catalog, res, err)
    }
    return true
})
```

`Collect` works in the caller's goroutine, one object at a time; catalogs are
independent, so collect several at once from goroutines of your own. Run it
from one place at a time per catalog, and not alongside a `DeleteCatalog` of
the same catalog.

## 🚧 Limitations

What Lake does not do, stated plainly. Most of it follows from the
[mental model](#-mental-model): these are chosen trade-offs, and anything that
changes one of them is a design change, not a bug fix.

**Status and deployment**

- **Alpha.** The v3 API may still change before `v3.0.0`, and a change may
  alter the object-path or Redis-key format with no migration path.
- **One Redis DB holds one Lake.** The key prefix is fixed at `lake3`; two
  Lakes in one DB would share every key. The same holds for the sample-cache
  Redis.
- **A shared bucket needs disjoint catalog names.** Object paths are the
  catalog name as it is, so two Lakes writing the same name into one bucket
  overwrite each other's snapshot objects.
- **The index Redis cannot be rebuilt from object storage.** A body is
  uploaded before its order is assigned: an object carries its catalog in its
  path (and, on OSS, its field path and merge type as metadata), but not its
  tsSeq, nor whether it was ever committed. Lose the index and the order of
  the writes is gone. What bounds the loss is the snapshot: a catalog's
  newest snapshot object is its whole document as of the stop in its file
  name, readable with any object-store tool, so only the writes after it are
  left as unordered bodies. That holds where snapshots are kept somewhere as
  durable as the bodies, and not for a catalog that was never snapshotted (no
  snap target, or never read). Persist the index and back it up like a
  database.
- **One Redis primary takes every commit; Redis Cluster is not supported.**
  The measured rate is about 13,000 commits per second on one connection to a
  local Redis (`BenchmarkNotify`). The 999,999-per-second seqid space bounds
  the numbering, not the throughput.
- **Two storage backends ship**, plus memory for tests: Aliyun OSS, and a
  directory tree (`storage/file`) that can hold snapshots only, since a
  filesystem cannot presign an upload. Any other store is a `storage.Storage`
  (and `storage.Presigner`) you implement.
- **The directory cache has no size limit and no timer.** `file.NewCache`
  keeps a time window of snapshots per catalog, and its `Sweep` removes
  files nobody has read for a given age, but only when the program calls
  it. Until then a catalog that is no longer written or read keeps its last
  cached snapshots on disk. Disk use is bounded by the number of catalogs
  cached, how fast they are snapshotted, the window and how often you
  sweep, not by a byte count.
- **Object paths carry no hash shard.** All objects of a catalog share its
  name as their key prefix. Object stores partition by key prefix, and OSS's
  own guidance for sustained very high request rates is a randomised prefix;
  Lake does not add one.

**Data model**

- **A catalog is one JSON document, always read whole.** A read fetches the
  snapshot and every delta after it and merges the entire document in memory;
  there is no field projection, no range read, no streaming. A snapshot save
  uploads the whole document again. Size documents accordingly — split a
  large entity into several catalogs.
- **Field paths address object members only.** Segments are identifiers
  (`/a/b`), so an array element cannot be addressed, and a key with a `.`, a
  `-` or a leading digit cannot be written by path (write its parent instead).
- **A write under a non-object parent is not rejected up front.** If `/tags`
  holds an array, a later write to `/tags/x` fails the merge and — like any
  body that cannot be applied — fails every read of the catalog until that
  delta is removed with `RemoveDelta`. If `/tags` holds a string, a number or
  `null`, it is silently replaced by an object. `WriteNotify` cannot tell: it
  never sees the document.
- **Bodies are not validated at write time.** `WriteNotify` neither fetches
  the object nor checks that it exists; an invalid, empty or missing body
  surfaces on the next read, as an error naming the delta.
- **An RFC 7396 write drops `null` members of objects inside arrays.** The
  body `{"a":[{"b":null,"c":1}]}` stores `{"a":[{"c":1}]}`; the RFC takes an
  array as it is. This is the behaviour of the merge-patch library Lake uses.
  Write the array with a Replace when its nulls matter — a Replace stores the
  value exactly.
- **Stored data is trusted.** Lake does not defend against its own storage
  returning wrong bytes. A snapshot is read back and used as it is, from the
  bucket or from a cache in front of it: one that was truncated or altered
  behind Lake's back yields a wrong document without an error, and the next
  snapshot is built on it.
- **No transaction across catalogs, no conditional write within one.**
  Writers to one catalog are ordered by when they notify, and later writes
  apply on top of earlier ones.
- **Order is notify order, in the Redis clock's seconds.** A tsSeq says when
  a write was committed, not when its body was produced or uploaded.
- **A handle is committed once only while its entry is in the log.** What
  makes two notifies the same write is the merge type, the path and the URI
  together. After a `RemoveDelta` or a `Collect` has removed the entry, the
  same handle commits a new write.
- **Catalogs cannot be enumerated.** There is no "list catalogs" and no
  prefix query; `IterateSnaps` yields only the catalogs that have a
  snapshot, and finds them by scanning the Redis keyspace.

**Derived values (`Sampler`)**

- **The loader must be a pure function of its declared catalogs.** There is
  no time-based refresh and no custom predicate; anything else the loader
  reads goes stale without Lake noticing.
- **No invalidation API.** After changing loader logic, delete
  `lake3:m:<indicator>` or rename the indicator.
- **Inputs are not one consistent cut.** Each catalog is observed atomically,
  the set of them is not: a sample over two catalogs may combine states a few
  milliseconds apart. The recorded version is exact for what was read, so the
  next call recomputes if either has moved since.
- **Keys are a `string` or a `[2]string` … `[4]string`** — no slice, no
  struct; a tuple element is never empty and never contains `/`.
- **The memo only grows.** One hash per indicator with no TTL, one field per
  key, and nothing removes a field. Put large or high-cardinality samples on
  an evictable Redis — where eviction drops a whole indicator at once.
- **The first read after a change pays the recompute**, and two processes may
  both pay it.

**Operations**

- **Nothing is deleted until you call `Collect`.** No background compaction
  or retention: index entries, delta objects and superseded snapshots grow
  with history until the program collects a catalog (see *Lake deletes only
  when you call Collect*). Sample fields are never deleted, and neither are
  the objects of a deleted catalog or the body of a removed delta.
- **No authentication or authorization, no upload size limit, no encryption
  or compression of bodies.** Each belongs to the layer in front of Lake or to
  the object store.
- **A `ListResult` is single-goroutine** for `Read*` calls.
- **No background repair.** A failed snapshot save is retried only by the
  next read; an upload that is never notified stays in the bucket.

## 🔄 Migrating from v2 to v3

v3 is **not** wire-compatible with v2. The headline changes:

- **Module path**: `…/lake/v2` → `…/lake/v3`.
- **Construction**: `NewLake(metaUrl, opts)` + Redis `lake.setting` → explicit
  `New(rdb, resolve, opts)`. `lake.setting`, `WithStorage`, and the
  `internal/config` layer are gone; storage is injected via a `Resolver`.
- **Storage is per-write + self-describing**: `WriteRequest` gains
  `Provider` + `Bucket`; the delta records `provider://bucket/path`. The delta
  member is now a JSON array `[mergeType, path, uri]` scored by its tsSeq, and a snapshot
  record is the snapshot's `uri`, scored by its stop — old members/snaps
  don't decode; flush and repopulate.
- **RFC 6902 removed**: only `MergeTypeReplace` (1) and `MergeTypeRFC7396` (2)
  remain.
- **`ClearHistory` removed** — `Collectable` lists what a catalog no longer
  needs and `Collect` deletes it, when the program calls it. **`AllSnaps` removed** — use
  `IterateSnaps`. **File API**, **`WriteRequest.Meta`**, and **`MotionSample`**
  removed (use `NewSampler`).
- **Snapshots auto-generate** to `WithSnapTarget`; omit it to disable.

If you depend on a removed surface and cannot rewrite yet, the v2 line is still
available (`go get github.com/hkloudou/lake/v2@latest`) — but note that no
current version, v2 included, is recommended for production (see the status note
at the top).

## 🤝 Contributing

- All tests pass (`go test ./...`), code is `gofmt`-clean, `go vet ./...` is clean.

## 📄 License

MIT — see [LICENSE](LICENSE).

## 🔗 Links

- **GitHub**: https://github.com/hkloudou/lake
- **Issues**: https://github.com/hkloudou/lake/issues
- **v2 branch (maintenance)**: https://github.com/hkloudou/lake/tree/v2
