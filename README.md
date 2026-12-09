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
- **📜 RFC Standard** — Full RFC 7396 (JSON Merge Patch), plus simple field Replace
- **⚡ High Throughput** — Up to 999,999 writes/sec per catalog (Lua-bound seqid)
- **🧩 Storage-agnostic** — Lake core imports no cloud SDK. You inject one
  `func(kind, provider, bucket) (Storage, error)` resolver; each delta records its
  own `provider://bucket/path` locator, so a catalog's bodies can span buckets/clouds
- **💾 Composable Caching** — opt-in `storage/cached` decorator (read-through Get,
  write-through Put) routes by object **Kind**: cache snapshots, skip short-lived
  deltas — so the next read skips a cold object-store fetch
- **🎯 Snapshot Acceleration** — read-path packed snapshots, async generation
- **🧮 Generic Sampling** — `NewSampler[T]` computes derived data on demand with
  a layered staleness policy; replaces v2's separate "meta" concept
- **🔍 Event Middleware** — `client.Use(handler)` for logging / monitoring

## 🧠 How it works

A Lake **catalog** is one JSON document — but Lake never stores it whole. It keeps
an ordered log of **deltas** (one per write) plus an occasional **snapshot** (a
packed checkpoint); a read merges `snapshot + later deltas` into the current
document.

Two stores, with distinct jobs:

- **Redis — the index.** Small pointers only: the per-catalog delta log (a ZSet)
  and the latest-snapshot pointer (one Hash). Never document bodies. It owns the
  *order* of writes — which object storage alone can't reconstruct — so it is
  **authoritative and must persist**.
- **Object storage — the bodies.** Every delta and snapshot body lives here (OSS
  / S3 / memory). Lake core imports no cloud SDK: you pass a **Resolver**,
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
state to roll back. `WriteNotify` is idempotent per handle (for an hour): a retry
after a lost response returns success without appending a second delta, so a
retried body can never overtake writes that landed in between.

**A read** fetches the snapshot pointer + delta log (1 atomic Redis op — a Lua
script returns both together, so a read can never pair a stale pointer with a
trimmed log), loads the bodies through the resolver, and merges them. With a
snapshot target configured a fresh snapshot is written back asynchronously, off
the read's critical path (every read with new deltas by default; raise
`WithSnapMinDeltas` on large, hot catalogs — each snapshot uploads the whole
document); wrap the resolver in the recommended `storage/cached` decorator and
bodies come from cache, not a cold fetch.

**Derived data** (`NewSampler`) is memoised in Redis keyed by the catalog's
version, so a service that reads samples rather than raw documents never
touches object storage on its hot path — see *Lake is a lazily materialized
view system* under Design Philosophy.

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

    // Recommended default: cache reads through a SEPARATE, ephemeral Redis
    // (allkeys-lru, no persistence — see Configuration). Cache snapshots (read on
    // every catalog read; a save warms them write-through) and skip deltas (read
    // once, then absorbed). Routing is by Kind, so snaps and deltas may even share
    // one bucket.
    cacheRDB := redis.NewClient(&redis.Options{Addr: "cache-redis:6379"})
    snapCache := cached.NewRedisCache(cacheRDB, 2*time.Hour)
    resolve := cached.Resolver(backends, func(kind storage.Kind, provider, bucket string) cached.Cache {
        if kind == storage.Snap {
            return snapCache
        }
        return nil // deltas: read straight from object storage
    })

    client := lake.New("my-lake", rdb, resolve,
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
    if _, err := http.DefaultClient.Do(req); err != nil {
        log.Fatal(err)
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
  absorbs it, then never again — rarely worth a Redis round-trip. (They're also
  client-uploaded via presign, so they could only ever be read-through cached,
  never write-through warmed.) For genuinely hot re-reads, hand `storage.Delta`
  a short-TTL `cached.NewRedisCache` instead.

Because routing is by Kind, **snapshots and deltas may share one bucket** — no path
inspection, no bucket split. Separate buckets stay tidier for independent
lifecycle/TTL, but they're no longer required to cache correctly.

The cache tier is a **separate, ephemeral Redis** (`maxmemory-policy allkeys-lru`,
no persistence) — never the index Redis, because a Redis instance's eviction policy
is server-wide and the authoritative index must not be evicted. The full tiered
wiring (snap vs delta vs the sample memo) and the Redis policy table are in
**Configuration** below.

## 📚 API Reference

### Client creation

```go
func New(prefix string, rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client
```

| Argument | Description |
|----------|-------------|
| `prefix` | Namespaces every Redis key and the seqid counter |
| `rdb` | The authoritative **index** Redis (must persist) |
| `resolve` | The single storage-injection point: `func(kind storage.Kind, provider, bucket string) (storage.Storage, error)` |

| Option | Description |
|--------|-------------|
| `WithSnapTarget(provider, bucket)` | Where Lake writes auto-generated snapshots. Omit — or pass both empty — → no auto-snapshotting (reads replay all deltas) |
| `WithSnapMinDeltas(n)` | Snapshot only once `n` deltas have accumulated past the current snap (default 1). Each snapshot uploads the whole document, so on a large, frequently written catalog the default turns every write into a full-document upload; `n` trades that for replaying up to `n-1` deltas per read |
| `WithSampleCacheRedis(rdb)` | Route the Sampler memo hash (`<prefix>:m:*`) to a separate, evictable Redis |
| `(*Client) Use(handler EventHandler)` | Register an event handler (safe on a live Client; copy-on-write) |

A Client has no background goroutines and nothing to close. `New` panics on an
empty `prefix`, nil `rdb`, or nil `resolve`; option constructors panic on
invalid input (`WithSnapTarget` on an ambiguous provider/bucket,
`WithSnapMinDeltas(0)`) — all programmer errors, caught at construction time.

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

| Package | Constructor | Presign |
|---------|-------------|---------|
| `storage/oss` | `oss.New(oss.Config{...}) → (*Client).Bucket(name)` | ✅ |
| `storage/mem` | `mem.New() → (*Store).Bucket(name)` | ❌ (tests) |

```go
type Storage interface {
    // path locates the object; catalog is context (lifecycle / metrics).
    Get(ctx context.Context, catalog, path string) ([]byte, error)
    Put(ctx context.Context, catalog, path string, data []byte) error
}
type Presigner interface { // optional; OSS-class only
    PresignPut(ctx context.Context, catalog, path string, opts PresignOptions) (PresignedUpload, error)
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
| `(*Client) WriteNotify(ctx, *WriteHandle) error` | Allocate the tsSeq and atomically record the delta (carrying `handle.URI`). **No storage op.** Idempotent per handle for an hour — safe to retry |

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
client := lake.New("my-lake", rdb, resolve)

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
its URI must name a delta object of its own `Catalog` (that catalog's path
prefix, a well-formed UUID, `.dat`), so it can only ever commit a delta into
the catalog it was issued for. The resolver is
the single definition of what `(provider, bucket)` means, so the URI the
issuing side records and the backend the notify side's readers fetch from can
never disagree. And the resolver is called once per handle, possibly
concurrently, so it must stay cheap: build SDK clients outside the closure, as
above. Lake does not authenticate callers: the presigned URL is the object
store's own credential for the upload, and whether a caller may begin or
notify a write is decided by whatever guards the two endpoints. Lake carries
no approval token between them, so the notify endpoint must authorize the
handle's `Catalog`, `Path` and `MergeType` exactly as the begin endpoint did —
a client can edit those fields between the two calls, and `WriteNotify`
commits what it is given.

**Handle integrity**: handles round-trip through clients Lake does not trust,
so `WriteNotify` checks that the URI's object path is a delta path of the
handle's own `Catalog` — that catalog's prefix, a 32-hex UUID, `.dat`. The
provider, bucket, key and UUID live only in the URI, so there is no separate
field that could disagree with it, and a tampered handle can never point one
catalog's index at another catalog's objects or at anything that is not a
delta. That is a data
integrity check, not authentication: who may mint or notify handles for a
catalog is decided at the HTTP layer in front of Lake.

`Provider` / `Bucket` must be ASCII `[a-zA-Z0-9][a-zA-Z0-9._-]*`, at most 128
bytes — Lake's own backend-agnostic sanity bound (both parts are recorded in
every delta's URI). Real
object stores impose tighter rules of their own (OSS / S3 buckets: 63 chars),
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
lake.MergeTypeReplace  // = 1: simple field replacement
lake.MergeTypeRFC7396  // = 2: RFC 7396 JSON Merge Patch (null removes)
```

### Read

| Function | Description |
|----------|-------------|
| `(*Client) List(ctx, catalog) *ListResult` | Snapshot info + delta index, read atomically in 1 Lua call |
| `(*Client) BatchList(ctx, catalogs) map[string]*ListResult` | The same for N catalogs in 1 pipelined round-trip |
| `ReadBytes / ReadString / ReadMap(ctx, *ListResult)` | Merged document as bytes / string / map |
| `Read[T any](ctx, *ListResult) (*T, error)` | Generic typed read |

A `ListResult` exposes `LatestSnap`, `Entries` and `Err`, plus three
accessors: `Exist()` (any persisted state), `LastUpdated()` (the data version:
score of the newest delta, else the snap stop, else 0) and `RemoveGen()` (the
removal generation observed with the list, `"0"` until the first
`RemoveDelta`). The last two are what a cross-catalog `WithShouldRefresh`
predicate compares against its recorded baseline.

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
   the first failure cancels the rest. A 0-byte object is an error naming the
   delta's tsSeq (the client uploaded nothing — unblock with `RemoveDelta`).
2. **Memoise.** Fetched delta bodies are kept on the `ListResult`, so reading
   the same `ListResult` again — or handing it to a `Sampler` loader that
   reads it — fetches no delta twice. The snapshot body is not kept: each
   `Read*` call fetches it again (from cache when the policy caches `Snap`).
   A `ListResult` is not safe for concurrent `Read*` calls.
3. **Merge** in score order, `Replace` then `RFC 7396` as recorded. The result
   never aliases a cached body, so callers may mutate it.
4. **Snapshot.** With `WithSnapTarget` set and at least `WithSnapMinDeltas`
   entries past the current snap, the merged document is handed to a detached
   goroutine (at most one per catalog in flight, bounded to 5 minutes) that
   uploads it and publishes the pointer behind the monotonic + removal-
   generation guard. Reads never wait for it.

### Sample (computed, cached)

`NewSampler[T]` is the single entry point for deriving secondary state from a
catalog. Construct one per `(indicator, T, loader)` and reuse it; it memoises
each catalog's computed value in the `<prefix>:m:<indicator>` Redis hash and
recomputes only when stale.

| API | Description |
|-----|-------------|
| `NewSampler[T](indicator, loader, …opts) *Sampler[T]` | Build a reusable sampler |
| `(*Sampler[T]) Sample(ctx, *ListResult) (T, error)` | One catalog: hit → 1 HGET, miss → loader + HSET |
| `(*Sampler[T]) Batch(ctx, map[string]*ListResult) map[string]*SampleResult[T]` | Many catalogs: 1 HMGET + concurrent loaders for misses |

```go
sampler := lake.NewSampler[Report]("daily",
    func(l *lake.ListResult) (Report, error) {
        data, err := lake.ReadMap(ctx, l)
        if err != nil {
            return Report{}, err
        }
        return buildReport(data), nil
    },
    lake.WithMaxAge(time.Hour),                              // recompute hourly even if unchanged
    lake.WithLoaderErrorDefault(Report{Status: "degraded"}), // served on loader error, never cached
)

report, err := sampler.Sample(ctx, client.List(ctx, "users"))
```

Staleness is layered: a **data-version floor** (always on) recomputes when the
catalog advanced past the cached version; `WithMaxAge(d)` and a custom
`WithShouldRefresh(fn)` predicate can only *add* recomputes. Loader errors (and
their `WithLoaderErrorDefault` / `WithLoaderErrorFallback` substitutes) are
per-call and never written back, so a transient blip can't freeze a degraded
value into the cache. The memo hash may live on a dedicated cache-tier Redis
(`WithSampleCacheRedis`); it's a derived cache — flush/restart merely
recomputes. There is no explicit invalidation call: when a loader's logic
changes, change the indicator name (`"daily"` → `"daily-v2"`). A deleted
catalog's entries linger (rejected by generation, overwritten on the next
compute) — Lake sweeps nothing.

### Backup

| Function | Description |
|----------|-------------|
| `(*Client) IterateSnaps(ctx, fn) error` | Stream each `(catalog, snap)` via HSCAN; stop when `fn` returns false |

`IterateSnaps` is the single enumeration primitive. Each `snap.URI` is a
complete object locator, so backup tooling can copy snapshots straight to an
archive. Accumulate a map inside `fn` if you want the whole set; Lake
intentionally bundles no map helper and no archive step — that belongs in a
caller-side `cmd`, not the core library.

```go
err := client.IterateSnaps(ctx, func(catalog string, snap lake.SnapInfo) bool {
    return copyToArchive(ctx, snap.URI) == nil // stop on first failure
})
```

### Operations

| Function | Description |
|----------|-------------|
| `(*Client) RemoveDelta(ctx, catalog, tsSeq) (bool, error)` | Remove one poison delta from the index (the body object stays). The **only** correct way to unblock a catalog wedged by an unappliable body |
| `(*Client) DeleteCatalog(ctx, catalog) (bool, error)` | Drop a catalog from the index — delta log, snap pointer, allocator; objects and cached samples stay. Returns whether it existed |
| `(*Client) Collectable(ctx, catalog) (int64, error)` | How many delta entries the current snapshot has absorbed (dead to every read). Report only — Lake never deletes; see *Lake never deletes* below |

`RemoveDelta` takes the `tsSeq` string verbatim from the merge error
(`merge failed (path=… tsSeq=1700000000_42 …)`). It is destructive — the
removed write disappears from every future read — and it is coherent with
derived state: the removal bumps the catalog's **removal generation**, so an
in-flight read that listed the removed delta can neither persist a snapshot
nor cache a sample computed from pre-removal state. That barrier is exactly
what a hand-issued `ZREM` would skip.

`DeleteCatalog` applies the same barrier to a whole catalog: the index step is
one atomic script that bumps the removal generation before dropping the log,
so an in-flight read cannot resurrect the catalog through a late snapshot save,
and the catalog may be written again immediately from an empty document.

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

### Storage URI

Each delta records where its body lives as `provider://bucket/path`, a complete
and portable object locator (`ossutil cp oss://bucket/path .` just works). The
object path is a Lake convention:

```
{md5(catalog)[0:4]}/{encoded(catalog)}/{uuid}.dat       # delta
{md5(catalog)[0:4]}/{encoded(catalog)}/{stopTsSeq}.snap # snap
```

For path safety the catalog is encoded: pure-lowercase `users` → `(users`,
pure-uppercase `USERS` → `)USERS`, mixed / non-ASCII → lowercased base32.
Catalog validation forbids `:` `|` `(` `)` so the forms never collide, and
names are capped at 128 bytes so the encoded form always fits one path
component on every backend (the base32 form of 128 bytes is 208 chars, under
the 255-byte filesystem limit). Sample indicators follow the same rules as
catalogs.

### Three-step direct upload

```
NewWriteHandle: UUID v4 → object path → resolve(provider, bucket).PresignPut(path)  (NO Redis op, NO Client)
(the caller PUTs the body to handle.Upload.URL)
WriteNotify: Lua → dedup by uri (a replay returns the original entry) → monotonic tsSeq alloc; ZADD [mergeType, path, tsSeq, uri]  (NO storage op)
```

Because tsSeq is allocated only at notify (after the upload), a slow or aborted
upload never appears in the index — nothing to wait for, nothing to roll back.
An aborted write leaves at most one orphaned object.

## 🏗️ Architecture

### Redis index

```
{prefix}:d:{catalog}    ZSet  # delta — per-catalog change log
  score  = timestamp + seqid/1e6        (e.g. 1700000000.000123)
  member = [mergeType, path, tsSeq, uri] (JSON array; written by the notify Lua via cjson)

{prefix}:s              Hash  # snap — deployment-wide, field = catalog
  value  = [tsSeq, uri]                 (JSON array; HSCAN drives IterateSnaps)
  field "{catalog}:rg" = removal generation (integer; absent until the first
  RemoveDelta / DeleteCatalog, read as "0"; IterateSnaps skips these fields)

{prefix}:m:{indicator}  Hash  # sample (memo) — per-indicator, field = catalog
  value  = [score, updatedAt, removeGen, data]  (score = data version, updatedAt = compute time)

{prefix}:seq:{catalog}  String  # tsSeq allocator — last issued "ts_seq" (7-day TTL)
  Notify floors each allocation by this pair, the snap stop, and the newest
  delta, so a backwards Redis clock step (failover, NTP) can never mint a
  duplicate tsSeq or a write that sorts below the snapshot bound.

{prefix}:n:{uri}        String  # notify dedup — the member committed for this write (1-hour TTL)
  A repeat WriteNotify for the same handle returns this entry instead of
  allocating again, so a retried write never overtakes later ones.
```

### Read flow

```
List          ── 1× Lua call (snap pointer + deltas after it, atomically)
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
read-path caching is opt-in and composed into your resolver with `storage/cached`,
backed by an ephemeral, LRU-evictable **cache Redis**:

```go
// Build the cache tiers ONCE and share the instances — don't construct a cache
// inside the policy. `backends` is the bare resolver from Quick Start; `resolve`
// is what you pass to lake.New. A snapshot Put warms the cache (write-through),
// so the next read skips a cold object-store GET. Routing is by Kind, not bucket.
cacheRDB := redis.NewClient(&redis.Options{Addr: "cache-redis:6379"}) // ephemeral, LRU
snapCache := cached.NewRedisCache(cacheRDB, 2*time.Hour) // snapshots: shared, long TTL
deltaCache := cached.NewRedisCache(cacheRDB, time.Minute) // deltas (optional): short TTL

resolve := cached.Resolver(backends, func(kind storage.Kind, provider, bucket string) cached.Cache {
    switch kind {
    case storage.Snap:
        return snapCache  // read on every read — always worth caching
    default:
        return deltaCache // optional; return nil for the simplest default (deltas are short-lived)
    }
})

client := lake.New("my-lake",
    redis.NewClient(&redis.Options{Addr: "main-redis:6379"}), // index (durable)
    resolve,
    lake.WithSnapTarget("oss", "my-bucket"),
    lake.WithSampleCacheRedis(cacheRDB), // sample memo shares the same cache tier
)
```

Cache keys are namespaced by `provider|bucket`, **not** by Lake prefix: two
deployments sharing one cache Redis whose resolvers map the same logical
`(provider, bucket)` to *different* physical buckets would read each other's
bytes. Give such deployments separate cache instances / DBs, or distinct names.

Everything in the cache Redis — snapshot bytes *and* the sample memo
(`WithSampleCacheRedis`) — is rebuildable, so `maxmemory-policy allkeys-lru` plus
per-key TTL evicts it safely; only the index Redis must persist. (Snapshot bytes
are one TTL'd string per object, evicted per-key; the sample memo is one Hash per
indicator, so LRU drops a whole indicator at once — both just recompute on the
next read.)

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
| `Sample` / `BatchSample` | `indicator` |
| `SampleCacheError` | `op`, `err` |
| `RemoveDelta` | `tsSeq` |
| `DeleteCatalog` | — |
| `SnapshotError` | `stop`, `err` — the async snapshot save failed (it is otherwise invisible: reads never wait for it) |

Events fire at operation **start** (before validation / Redis I/O), so
handlers observe every attempt; `SampleCacheError` / `SnapshotError` fire when
the corresponding failure happens.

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
invalidated by the log's own version — the catalog's `LastUpdated()` score and
its removal generation, both recorded with each cached sample. So on the paths
a service actually runs, nothing touches object storage:

| Path | What it costs |
|------|---------------|
| Write commit (`WriteNotify`) | one Redis Lua call |
| Derived read (`Sample` on a hit) | `List` + `HGET`: two Redis round-trips |
| Derived read, many catalogs (`Batch`) | `BatchList` + `HMGET`: two round-trips for the whole set |
| Recompute (first read after a change) | the snapshot + the deltas since it, then the loader |

Object storage is left with two jobs — holding history cheaply, and supplying
the raw material when a view is recomputed. The recompute is lazy: a catalog
nobody reads is never recomputed, which is the opposite trade-off from a
streaming materializer (Flink, Materialize) that recomputes on every write
whether or not anyone looks. The closest relative is a CouchDB view, which is
also refreshed on read and keyed by a sequence number.

Snapshots bound the recompute's I/O, not just a plain read's: `List` returns
the snapshot pointer and only the deltas *after* its stop, so a loader's
`ReadMap` fetches one snapshot body plus at most `WithSnapMinDeltas`-ish
deltas, never the catalog's whole history. The loader itself still runs over
the full current document (there is no incremental-update hook; carry any
running state inside `T` if a metric can be updated incrementally).

Three consequences to plan around:

- The first reader after a change pays the recompute. `Sample` single-flights
  that per process; two processes can both recompute and both `HSET` — correct,
  just redundant.
- Sample values are Redis-resident, so they are priced as memory:
  `size(T) × catalogs × indicators`. Route large samples to an evictable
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
reference above. (Do NOT
hand-`ZREM` the member: that bypasses the removal-generation barrier, so an
in-flight read could persist a snapshot that resurrects the removed write.)
Keeping bodies valid before upload is the contract.

### Snapshot save failure is not user-visible

A snapshot is an optimization. If the async save fails, the next read
regenerates it. Reads never wait for a snapshot to be persisted. With no
`WithSnapTarget`, snapshotting is simply off — reads replay all deltas.

A snapshot is the *whole* document, so its cost scales with document size,
not with the number of new deltas. The default (`WithSnapMinDeltas(1)`) keeps
replay at zero for read-heavy catalogs; for a large document that is written
and read continuously, raise it so each upload absorbs several writes.

### Lake never deletes

There is no compaction, no reaper, no sweep. Every delta entry, every delta
object and every snapshot object stays where it landed; `DeleteCatalog` and
`RemoveDelta` are the only subtractions, both explicit operator calls on the
index alone. Left alone, the index and the bucket grow with history. That is
correct — reads only ever touch the snapshot and the deltas after it — just
not free, and keeping history is the supported choice today.

What is dead is still well defined, courtesy of tsSeq being unique and
monotonic per catalog: the delta entries at or before the live snapshot's
stop, the objects they name, and every snapshot object of the catalog other
than the one the pointer names. `Collectable(ctx, catalog)` reports the first
of these, so you can see how much history a catalog carries.

If you build a sweep on that definition, it is yours — and these are the ways
a naive one loses data:

- **In-flight reads.** A read is bounded only by its caller's context and may
  still be fetching what the pointer it listed had absorbed. Objects need a
  grace longer than your longest read, started when *you* observed the
  pointer's identity (stop + URI, via `List` or `IterateSnaps`) and restarted
  whenever it changes. The index trim itself
  (`ZREMRANGEBYSCORE {prefix}:d:{catalog} -inf {stop score}`) needs no grace:
  reads observe pointer and log in one atomic call. (A `ZREM` on a *live*
  delta is never safe; that is what `RemoveDelta` is for.)
- **In-flight snapshot saves.** A snapshot object exists before its pointer is
  published — for up to the save timeout, five minutes. Never delete an object
  younger than the grace, whatever the pointer says.
- **`DeleteCatalog`.** It resets the catalog's sequence, so a same-second
  re-creation can mint live tsSeqs at or below a stop you recorded. Exclude
  the whole sweep cycle, grace included, from deleting the same catalog.
- **Names.** `{stop}[-g{gen}].snap` names do not sort, and several generations
  can share one stop. Select by reference — the trimmed entries' URIs, the
  live pointer's URI — never by name.
- **Replayed handles.** The notify dedup record lives one hour; a handle
  notified again after that commits a *new* entry with the *same* URI. If a
  sweep has already deleted that object, the replay is a poison delta: repair
  it with `RemoveDelta`, and treat a replay that late as the client bug it is.

## 🔄 Migrating from v2 to v3

v3 is **not** wire-compatible with v2. The headline changes:

- **Module path**: `…/lake/v2` → `…/lake/v3`.
- **Construction**: `NewLake(metaUrl, opts)` + Redis `lake.setting` → explicit
  `New(prefix, rdb, resolve, opts)`. `lake.setting`, `WithStorage`, and the
  `internal/config` layer are gone; storage is injected via a `Resolver`.
- **Storage is per-write + self-describing**: `WriteRequest` gains
  `Provider` + `Bucket`; the delta records `provider://bucket/path`. The delta
  member is now a JSON array `[mergeType, path, tsSeq, uri]` and the snap value
  `[tsSeq, uri]` — old members/snaps don't decode; flush and repopulate.
- **RFC 6902 removed**: only `MergeTypeReplace` (1) and `MergeTypeRFC7396` (2)
  remain.
- **`ClearHistory` removed** — Lake no longer deletes anything; `Collectable`
  reports what a sweep of yours may remove. **`AllSnaps` removed** — use
  `IterateSnaps`. **File API**, **`WriteRequest.Meta`**, and **`MotionSample`**
  removed (use `NewSampler[T]`).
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
