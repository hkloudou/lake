# Lake V3

[![Go Version](https://img.shields.io/badge/go-%3E%3D1.25-blue)](https://golang.org/)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Latest tag](https://img.shields.io/github/v/tag/hkloudou/lake?sort=semver)](https://github.com/hkloudou/lake/tags)

> Lake is a time-ordered delta journal for a JSON document: a write appends a
> time-sequenced patch, a read folds the patches in order into the current
> document. Delta bodies live in object storage, the ordering index in Redis;
> history can be snapshotted and pruned. It is not a data lake — the name only
> borrows "bodies in object storage".

> **⚠️ Status: not production-ready.** v3 is alpha: its API, object paths and
> Redis keys may still change before `v3.0.0`, with no migration path. The v2
> line is not recommended for new production use either.

## 🧠 How it works

A Lake **catalog** is one JSON document, but Lake never stores it whole. It
keeps an ordered log of **deltas** (one per write) and **snapshots** (packed
checkpoints); a read merges the live snapshot with the deltas after it.

Two stores, with distinct jobs:

- **Redis — the index.** Per catalog, the delta log and the snapshot records,
  a ZSet each, and in both an entry is one thing: the URI of an object, at a
  score that is its place in the order. It owns the *order* of writes, which
  object storage alone cannot reconstruct, so it is authoritative and **must
  persist**.
- **Object storage — everything else.** Every delta and every snapshot is an
  object named by a URI `provider://bucket/path`. A delta's object holds the
  whole write: the body, and as metadata where in the document it goes and
  how it merges. Lake imports no cloud SDK: you pass a **Resolver**,
  `func(kind, provider, bucket) (Storage, error)`, and Lake calls what it
  returns.

**A write is three steps, and the bytes never pass through Lake:**

```
NewWriteHandle → a UUID object path + a presigned PUT URL, with the
                 field path and merge type signed into it        (no Redis, no Client)
your client    → PUT the body straight to object storage
WriteNotify    → one Lua call: next tsSeq, append the URI        (no storage)
```

The entry exists only from `WriteNotify`, after the upload. An aborted upload
never appears in the index and leaves at most one orphaned object: there is
no pending state and nothing to roll back. A handle is committed once — a
retried notify finds its entry and returns success — so a retried body can
never overtake the writes that landed in between.

**A read** is one atomic Lua call (the live snapshot and the entries after
it), a fetch of the objects through the resolver, and a merge. With a snapshot
target set, the merged document is saved as the next snapshot, asynchronously.

**A derived value** (`Sampler`) is cached in Redis together with the version
of every catalog it was computed from, so a service that reads samples
touches object storage only after one of them changed.

### Principles

Each one removes something; together they explain what is not in the API.

1. **Lake creates one thing: the order of writes.** The notify script reads
   Redis's clock, assigns the catalog's next `tsSeq` and appends the entry.
   Documents, snapshots and samples are derived from that log.
2. **A name is all the structure there is.** A catalog name is free-form
   segments joined by `/`, and Lake never parses them. Tenants, entities and
   "fields" are a convention in the name — `acme/c42/orders`,
   `_common/c42/profile`. There is no tenant, no schema, no parent/child
   relation and no listing by prefix: you know the names you wrote.
3. **A derived value is a function of the catalogs it reads.** It is valid
   exactly while none of them has changed. No timer, no custom predicate, no
   invalidation call.
4. **Two truths, everything else a cache.** Object storage for the bodies,
   the index Redis for their order. Snapshots, cached bodies and samples can
   be rebuilt — until you `Collect` a catalog: then the snapshots it keeps
   are the only copy of the history before them.
5. **Fixed beats configurable.** Redis keys start with `lake3`, an object
   path is the catalog name as it is, a Sampler takes no options. A knob
   exists only where deployments genuinely differ.
6. **Nothing runs in the background, nothing is deleted unasked.** No
   compaction, no timers; the only goroutine that outlives a call is the
   snapshot save a read hands off.
7. **Whoever calls Lake is trusted.** The program that calls it holds the
   storage keys and the index, so nothing it could do through Lake is beyond
   what it can do without. Lake checks what comes from outside — a handle
   that went through a client, a body a client uploaded, an answer from the
   network — and does not guard against its own caller. A `ListResult`
   changed before it is read, a resolver that returns nothing, a loader
   that ignores its context: those are that program's to get right.
8. **Any number of processes, and twice does no harm.** Reads, snapshot
   saves and writes come from many processes at once, and none of them knows
   of the others. So every step may be taken again, by the same process or
   by another, and leaves what once would have left: a snapshot saved by two
   readers is the same snapshot, a handle notified again is the same write
   while its entry is in the log, an object deleted again is gone, a sample
   computed twice is one value. The one thing that happens once is the order
   (principle 1). What a process does to save work — sharing a fetch between
   its own reads, saving one snapshot of a catalog at a time — is a saving
   and nothing rests on it; where it cannot tell whether a step was taken,
   it takes it again.
9. **When in doubt, leave it to the caller.** Authentication, tenancy,
   retention, body validation, upload size: the embedding program already
   has a policy for each. The price is written down under
   [Limitations](#-limitations).

## 🚀 Quick Start

```bash
go get github.com/hkloudou/lake/v3@latest
```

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
    // 1. Wire the pieces. There is no global state.
    rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
    oss, _ := lakeoss.New(lakeoss.Config{Region: "cn-hangzhou", AccessKey: ak, SecretKey: sk})

    backends := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
        if provider != "oss" {
            return nil, fmt.Errorf("unknown provider %q", provider)
        }
        return oss.Bucket(bucket), nil
    }

    // Recommended: a local directory in front of the bucket answers snapshot
    // reads. Deltas are never cached (see Caching).
    snapCache := lakefile.NewCache("/var/cache/lake", 5*time.Minute)
    resolve := cached.Resolver(backends, func(provider, bucket string) cached.Cache {
        return snapCache
    })

    client := lake.New(rdb, resolve, lake.WithSnapTarget("oss", "my-bucket"))
    ctx := context.Background()

    // 2. Mint a handle: an object path and a signed PUT URL. No Redis, no
    //    Client: any process that holds the storage credentials can do this.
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

    // 3. Upload the body yourself, with every header of h.Upload.Headers,
    //    and follow no redirect: Go repeats a redirected PUT as a GET, and
    //    that GET's 200 would pass for the upload's.
    body := []byte(`{"name":"Alice","age":30}`)
    req, _ := http.NewRequestWithContext(ctx, h.Upload.Method, h.Upload.URL, bytes.NewReader(body))
    for k, v := range h.Upload.Headers {
        req.Header.Set(k, v)
    }
    uploader := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
        return http.ErrUseLastResponse
    }}
    resp, err := uploader.Do(req)
    if err != nil {
        log.Fatal(err)
    }
    resp.Body.Close()
    if resp.StatusCode != http.StatusOK {
        log.Fatalf("upload: %s", resp.Status) // notify only after the store accepted the body
    }

    // 4. Commit. This is the moment the write gets its place in the order.
    if err := client.WriteNotify(ctx, h); err != nil {
        log.Fatal(err)
    }

    doc, _ := lake.ReadString(ctx, client.List(ctx, "users"))
    fmt.Println(doc)
}
```

## 📚 API Reference

### Client

```go
func New(rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client
```

`rdb` is the index Redis, which must persist. `resolve` is the single place
storage is injected.

| Option | Description |
|--------|-------------|
| `WithSnapTarget(provider, bucket)` | Where snapshots are written. Without it there are no snapshots and every read replays the whole log |
| `WithSnapMinDeltas(n)` | Save a snapshot only once `n` deltas lie past the live one (default 1). A snapshot uploads the whole document, so on a large, busy catalog raise `n`: it trades those uploads for replaying up to `n-1` deltas per read |
| `WithSampleCacheRedis(rdb)` | Keep the Sampler memo (`lake3:m:*`) on a separate, evictable Redis |
| `(*Client) Use(handler)` | Register an event handler (see [Events](#events)) |

A Client has no background goroutines and nothing to close. `New`, the option
constructors and `Use` panic on invalid arguments: those are programmer
errors.

- **One Redis DB holds one Lake.** Every key starts with the fixed prefix
  `lake3`. Two deployments use two DBs, for the index and for the sample
  cache alike.
- **Lakes that share a bucket need disjoint catalog names.** An object path
  is the catalog name as it is.
- **Redis.** Developed and tested against Redis 7. Only the `EVAL` permission
  is strictly needed (`EVALSHA` with a full `EVAL` fallback). **Redis Cluster
  is not supported** for the index: a script uses a catalog's three keys,
  which hash to different slots. Use a standalone or primary-replica Redis.

### Storage

```go
type Storage interface {
    // path is the object key within the bucket: the catalog name, "/", a file name.
    Get(ctx context.Context, path string) ([]byte, error)
    Put(ctx context.Context, path string, data []byte) error
}
// A backend that holds deltas is also these two.
type Presigner interface { // an upload URL with opts.UserMetadata signed into it
    PresignPut(ctx context.Context, path string, opts PresignOptions) (PresignedUpload, error)
}
type MetaGetter interface { // Get, with that metadata: keys as given, in lower case
    GetWithMeta(ctx context.Context, path string) (data []byte, meta map[string]string, err error)
}
type Deleter interface { // optional: needed by Collect
    // nil when the object is deleted or was not there; an error for anything else
    Delete(ctx context.Context, path string) error
}
type Kind uint8 // Delta | Snap: which class of object is being resolved
type Resolver func(kind Kind, provider, bucket string) (Storage, error)
```

| Package | Use | Holds deltas | Delete |
|---------|-----|--------------|--------|
| `storage/oss` | `oss.New(oss.Config{...})`, then `.Bucket(name)` | ✅ | ✅ |
| `storage/file` | `file.New(root)`, then `.Bucket(name)`: snapshots only | ❌ | ✅ |
| `storage/mem` | `mem.New()`, then `.Bucket(name)`: tests; it returns metadata but does not presign | ❌ | ✅ |
| `storage/cached` | a decorator for snapshot backends (see [Caching](#caching)) | ❌ | as wrapped |

A store of your own holds deltas if a presigned upload can carry signed
metadata and a GET returns it, as with `x-oss-meta-*` on OSS and
`x-amz-meta-*` on S3. Keys are lower-case letters, digits and `-`.

Keep the resolver cheap and safe for concurrent use. A Client remembers what
it resolved, but `NewWriteHandle` calls the resolver for every handle. Build
SDK clients once, outside the closure, and only look them up inside.

`oss.Config` is a region and a key pair, nothing else. `Region` is OSS's id
of the region (`cn-hangzhou`, `ap-southeast-1`): it is what a request is
signed for, and it is the address too, the bucket in front of
`oss-{region}.aliyuncs.com`. There is no endpoint to give, so a domain of
your own, the acceleration endpoint and any other address are not supported;
nor are the regions whose hosts are not of that form, the finance cloud's
(`oss-cn-hzfinance`, `oss-cn-shanghai-finance-1-pub`).

Which network Lake's own requests take is not a setting either. Inside
Alibaba Cloud Function Compute, when `FC_REGION` names the same region, they
go to the region's internal host; everywhere else, to the public one. An
upload URL always names the public host: it is handed to a client, and a
client is anywhere.

The backend speaks OSS's HTTP API itself, with the standard library alone: no
SDK comes with it. Lake makes four kinds of request — a GET, a PUT, a DELETE
and a URL for a client's upload — and signs all four the same way, with
OSS's signature version 4 carried in the URL.

#### Providers kept in Redis

A resolver written by hand, as in Quick Start, puts the region and the keys
of a provider into every program. `lake.Providers` takes them from one place
instead, the Redis hash `lake3:providers`: a field is a provider's name, as
it stands in front of a URI, and its value is the settings to open it with.

```bash
redis-cli HSET lake3:providers oss '{"type":"oss","region":"cn-hangzhou","accessKey":"…","secretKey":"…"}'
```

```go
// custom: the providers of this machine alone (a directory, a store in memory).
custom := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
    if provider == "file" {
        return files.Bucket(bucket), nil
    }
    return nil, fmt.Errorf("unknown provider %q", provider)
}

resolve, err := lake.Providers(ctx, rdb, custom, lakeoss.Type)
client := lake.New(rdb, resolve, lake.WithSnapTarget("oss", "snaps"))
```

The resolver it returns works in two stages, by name:

1. **A name in the hash is opened from its settings**, by the type its
   `"type"` names. The custom resolver is not asked, so what a name means is
   said in one place and no program can point it elsewhere.
2. **Any other name goes to the custom resolver**: what belongs to one
   machine and has no place in settings all share. Pass `nil` to have none.

- A provider that is in the hash and cannot be opened is an error, and never
  falls through to the custom resolver: bad settings must not send a write
  somewhere else. Settings that are not JSON, name no type, or that their
  type cannot open fail `Providers` itself.
- The types a program supports are the ones it lists: `lakeoss.Type` today,
  any `storage.ProviderType` of your own beside it. Settings of a type it
  did not list are another program's, and are an error only when that
  provider is asked for.
- The hash is read once, when `Providers` is called. Changed settings take
  effect in programs started after the change.
- Whoever can read this Redis can read the settings, keys included. It is
  already trusted with the index; give the keys no more reach than the
  buckets need.
- A cache goes around the result: `cached.Resolver(resolve, policy)`.

#### Caching

`cached.Resolver(inner, policy)` puts a cache in front of the snapshots of
the backends your resolver returns; `policy(provider, bucket)` picks the
cache, or `nil` for none. `Get` reads through it and `Put` writes through it,
so a snapshot that was just saved is already warm.
`cached.Wrap(namespace, backend, cache)` does the same for one `Storage`.

**An empty snapshot is never cached.** No snapshot is empty, so an empty
answer from the backend is an error, and it is stored nowhere: the next read
asks the backend again. (Known and accepted: an empty entry that a cache
took in before v3.0.0-alpha.28 stays there and goes on being refused. Clear
that cache.)

**Snapshots are cached, deltas never.** A snapshot is read on every read of
its catalog. A delta is read only until the next snapshot absorbs it, and it
is read together with its metadata, which a cache of bytes does not keep: the
resolver's own backend is used for deltas as it is. The two may share a
bucket.

Two caches ship:

- **`file.NewCache(root, window)` — a local directory.** No extra service,
  nothing held in memory; each instance fetches a snapshot from the bucket
  once.
- **`cached.NewRedisCache(rdb, ttl)` — a Redis shared by all instances.**
  Warm everywhere at once, at the price of whole documents in memory. It must
  be a separate Redis with `maxmemory-policy allkeys-lru` and no persistence,
  never the index Redis: eviction is server-wide and the index must not be
  evicted.

| Property | Index Redis | Cache Redis |
|----------|-------------|-------------|
| Persistence | ✅ AOF + RDB | ❌ off |
| Eviction | ❌ none | ✅ `allkeys-lru` |
| Losing it | loses the order of writes | costs a recompute |

Cache entries are named by `provider/bucket` and the object path. Two
deployments whose resolvers map one `(provider, bucket)` to different
physical buckets must not share a cache. Build each cache once and return the
same instance from the policy.

**How the directory cache keeps itself small.** Lake starts no timers, so
this is all there is:

- *Nothing expires with age.* A snapshot never changes and stays a catalog's
  live one until a newer one is saved, however long that takes.
- *Each catalog keeps a window of its own history.* When an entry is written,
  the catalog's snapshots whose stop lies more than `window` before the
  newest one's are deleted. The window is on the catalog's timeline, not the
  clock: it is how long a reader may take between listing a catalog and
  fetching the snapshot it was pointed at. Below one second means the
  default, five minutes.
- *`Sweep(ctx, age)` removes files not read for `age`*, for the catalogs
  nobody writes any more. Call it when it suits, say nightly. A hit on a file
  untouched for over an hour sets its modification time to now, so a file in
  use never looks old; give `Sweep` an age well above that hour. It returns
  the number of files removed and the bytes that remain.
- *Any file may vanish or be damaged without harm.* Each file ends in a
  CRC-32C over its name and content; one that is missing, cut short or does
  not check out is a miss, answered from the bucket. A failed cache write is
  ignored.

```go
cacheRDB := redis.NewClient(&redis.Options{Addr: "cache-redis:6379"}) // evictable
client := lake.New(rdb, resolve, // resolve and snapCache as in Quick Start
    lake.WithSnapTarget("oss", "my-bucket"),
    lake.WithSampleCacheRedis(cacheRDB),
)

go func() { // once a day, drop the cache files nothing has read for a week
    for range time.Tick(24 * time.Hour) {
        removed, remaining, err := snapCache.Sweep(context.Background(), 7*24*time.Hour)
        log.Printf("lake cache sweep: removed=%d remaining=%dB err=%v", removed, remaining, err)
    }
}()
```

#### A directory as the snapshot store

`file.New(root)` keeps objects at `root/bucket/path` on a local disk, a NAS
mount or JuiceFS. A filesystem cannot presign an upload, so it holds
snapshots and never deltas:

```go
files := lakefile.New("/mnt/lake")
// in the resolver:  case "file": return files.Bucket(bucket), nil
client := lake.New(rdb, resolve, lake.WithSnapTarget("file", "snaps"))
```

Every process that reads a catalog must see the same tree (the mount point
may differ per machine), and the filesystem must be case-sensitive, as
catalog names are.

**The file backend is meant for caches.** A snapshot is written to a
temporary file, its bytes are flushed and it is renamed into place; Lake
does not sync the directory. So whether the new name survives a crash is
up to the filesystem: if it is lost, the write had already succeeded and
the index records the snapshot, and every read of the catalog fails. Use
`file.New` as the snapshot store only on a filesystem that makes a rename
durable by itself; on a local disk, use the cache instead, where a lost
file is only a miss.

### Write

| Step | What happens |
|------|--------------|
| `NewWriteHandle(ctx, WriteRequest, resolve, opts...) (*WriteHandle, error)` | Picks a UUID object path and presigns a PUT on `resolve(Delta, Provider, Bucket)`, with `Path` and `MergeType` signed into it as the object's metadata. The backend must be a `storage.Presigner` and a `storage.MetaGetter`. No Redis, no Client |
| the caller's HTTP PUT | To `handle.Upload.URL`, with `handle.Upload.Method` and every header of `handle.Upload.Headers` exactly: the object store refuses an upload that leaves one out or changes it |
| `(*Client) WriteNotify(ctx, *WriteHandle) error` | Assigns the tsSeq and appends the URI. No storage call. Safe to retry |

```go
type WriteRequest struct {
    Catalog   string    `json:"catalog"`
    Path      string    `json:"path"`      // "/" is the whole document
    MergeType MergeType `json:"mergeType"` // 1 = Replace, 2 = RFC 7396
    Provider  string    `json:"provider"`  // e.g. "oss"
    Bucket    string    `json:"bucket"`
    Shard     string    `json:"shard,omitempty"` // optional: spread the bucket's load (see Object paths)
}

type WriteHandle struct {
    Catalog string `json:"catalog"`
    URI     string `json:"uri"` // provider://bucket/key: the write's entry in the index

    Upload storage.PresignedUpload `json:"upload,omitzero"` // {url, method, headers}; not needed to notify
}
```

Options: `WithUploadTTL(d)` (default 15 minutes), `WithUploadContentType(ct)`.

```go
lake.MergeTypeReplace // = 1: set the value at Path
lake.MergeTypeRFC7396 // = 2: JSON Merge Patch at Path (null removes)
```

The numbers are stored with every write and never change. `Path` and
`MergeType` are not in the handle: they are in the upload's signed headers
(`x-oss-meta-path`, `x-oss-meta-merge-type` on OSS), are stored with the
object, and a read takes them from there.

A merge patch is applied as [RFC 7396](https://www.rfc-editor.org/rfc/rfc7396)
defines it, with the value at `Path` as its target; the tests are the RFC's
own cases. Both kinds of write make an object of whatever is in their way: a
write to `/user/name` where `/user` is a number, a string, an array or
`null` replaces it by `{"name": …}`, as the RFC does with a target that is
not an object.

Merging is written on Go's `encoding/json` alone (the module's one
dependency is the Redis client) and never turns a document into Go values:
only the objects a write goes into are taken apart. What no write touches
comes out byte for byte as it went in — a number's digits, a string's
escapes, the order of members. A written member stays where it is and a new
one goes last. The document is read once per read, however many writes there
are to apply.

**Issuing and committing may be two processes.** `NewWriteHandle` takes a
Resolver, not a Client. An API server with the storage credentials mints
handles and returns them as JSON; browsers upload directly and post the
handle back; a service with the index Redis decodes it and calls
`WriteNotify`. `Upload` may be dropped on the way back.

**What Lake checks, and what it leaves to you.** A handle comes back through
a client Lake does not trust. `WriteNotify` requires its URI to be a delta
object of its own `Catalog` — the catalog name, `/`, a 32-hex UUID, `.dat` —
so a handle can never point one catalog at another's objects. What the write
does is beyond the client's reach altogether: the field path and the merge
type are fixed by the upload's signature, not carried in the handle. What is
left to whoever guards the notify endpoint is the handle's `Catalog`, and the
provider and bucket in its URI: authorize them there as at begin.

- `Provider` and `Bucket` are ASCII `[a-zA-Z0-9][a-zA-Z0-9._-]*`, at most 128
  bytes each. The object store's own, tighter rules still apply.
- **An uploader follows no redirect.** The URL is signed for one address. A
  client that follows one may repeat the PUT as a GET at the other address,
  and take that GET's `200` for the upload's.
- **An object is created once.** The OSS URL is signed with
  `x-oss-forbid-overwrite`. An upload retry that gets
  `409 FileAlreadyExists` has succeeded: go on to `WriteNotify`. This holds
  only on a bucket whose versioning was never turned on (see
  [Limitations](#-limitations)).
- **Bodies are stored as uploaded.** Encrypt at rest with the object store
  (OSS SSE); compress on the client if you want to.
- **Lake does not bound the upload size** and does not look at the body: see
  [Limitations](#-limitations).

### Read

| Function | Description |
|----------|-------------|
| `(*Client) List(ctx, catalog) *ListResult` | The live snapshot and the entries after it, in one atomic Lua call |
| `(*Client) BatchList(ctx, catalogs) map[string]*ListResult` | The same for many catalogs in one round-trip |
| `ReadBytes / ReadString / ReadMap(ctx, *ListResult)` | The merged document |
| `Read[T any](ctx, *ListResult) (*T, error)` | The merged document, decoded into `T` |

A `ListResult` has `LatestSnap`, `Entries` and `Err`, plus `Exist()` and
`LastUpdated()`: the score of the newest delta, else of the snapshot's stop,
else 0. Its whole part is the Unix second of that change.

```go
list := client.List(ctx, "users")
if list.Err != nil {
    return list.Err
}
profile, err := lake.Read[UserProfile](ctx, list)
```

A `Read*` call:

1. **Fetches** the snapshot and the delta objects concurrently (at most 10
   deltas in flight; the first failure cancels the rest). One GET returns a
   delta's body and its metadata. An object that is empty, or does not carry
   the field path and merge type it was signed with, is an error that names
   the delta's tsSeq. A panic in a Resolver or a backend comes back as the
   read's error.
2. **Keeps what it fetched** on the `ListResult` — each entry's `Path`,
   `MergeType` and `Body`, which are empty until then — so reading it again
   fetches no delta twice. That is also why a `ListResult` is not safe for
   concurrent `Read*` calls. The snapshot body is not kept.
3. **Merges** in tsSeq order. The result shares no memory with a cached
   body.
4. **Hands off a snapshot save**, when a snapshot target is set and at least
   `WithSnapMinDeltas` entries were merged: one detached goroutine per
   catalog, bounded to 5 minutes. The snapshot is recorded only if the write
   it stops at is still in the log. Reads never wait for the save; if it
   fails (event `SnapshotError`), the next read saves one.

### Sample

A `Sampler` computes a value from one or more catalogs and caches it. It is
three things, fixed at construction: an **indicator** (the computation's
name; same charset as a catalog name), a **names** function (for a key, the
catalogs the value is computed from) and a **loader** (computes the value
from the listings of exactly those catalogs).

| API | Description |
|-----|-------------|
| `NewSampler(indicator, names, loader) *Sampler[K, T]` | No options |
| `(*Sampler[K, T]) Sample(ctx, *Client, key K) (T, error)` | One listing round-trip + one `HMGET`; the loader runs only on a miss |
| `(*Sampler[K, T]) Batch(ctx, *Client, keys []K) map[K]*SampleResult[T]` | The same two round-trips for all keys (a catalog shared by several keys is listed once); loaders run 10 at a time; errors are per key |

```go
// A risk score per (tenant, company), from the tenant's own document and one
// that every tenant shares. The naming is this application's convention.
var risk = lake.NewSampler("risk",
    func(k [2]string) []string { // k = {tenant, company}
        return []string{
            k[0] + "/" + k[1] + "/orders",
            "_common/" + k[1] + "/profile",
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
out := risk.Batch(ctx, client, [][2]string{{"acme", "c42"}, {"globex", "c42"}})
```

**The refresh rule is one sentence:** a cached value is served only while
every catalog its key reads is unchanged — no write, no `RemoveDelta` of its
newest write, no `DeleteCatalog` since it was computed. Above, a write to
`_common/c42/profile` recomputes every tenant's score for that company on its
next read; a write to `acme/c42/orders` recomputes acme's alone. A new
snapshot changes nothing. So **the loader must depend on nothing but its
inputs**: one that also reads a database or the clock keeps serving its first
answer.

- **Keys.** `K` is a `string` or a `[2]string`, `[3]string`, `[4]string`.
  An element of a tuple is one name segment: never empty, never containing
  `/`. A plain `string` key may be a whole catalog name.
- **Where it lives.** One Redis hash per indicator, `lake3:m:<indicator>`,
  one field per key, no TTL: nothing removes a field. If that Redis is
  unreachable or has evicted the hash — eviction drops a whole indicator at
  once — the loader runs.
- **Errors.** A loader error or panic is that key's error and is never
  cached; a listing error names the input that failed.
- **Shared runs.** Concurrent callers of one key at one version share one
  loader run, within a process. Each caller is bound by its own `ctx` only.
- **When the loader's logic changes,** Lake cannot know. Delete the hash
  (`DEL lake3:m:risk`) or rename the indicator (`"risk-v2"`). Changing what
  the names function returns needs neither.

### Operations

| Function | Description |
|----------|-------------|
| `(*Client) RemoveDelta(ctx, catalog, tsSeq) (bool, error)` | Remove one entry from the log; its object stays |
| `(*Client) DeleteCatalog(ctx, catalog) (bool, error)` | Remove a catalog's log and snapshot records; objects and cached samples stay |
| `(*Client) IterateSnaps(ctx, fn) error` | Call `fn(catalog, snap)` with every catalog's live snapshot until it returns false |
| `(*Client) Collectable` / `Collect` | List / delete what a catalog no longer needs (see [Collect](#collect)) |

**`RemoveDelta`** is for the delta that fails every read. Lake does not
look at a body when it is committed, so one that cannot be applied — invalid
JSON, a body nested too deep for its path — fails the merge on every read,
and no snapshot gets past it. The error names the entry; pass its `tsSeq`
(`1700000000_42`) as it is. There the removal is exact: nothing can hold a
delta that never merged.

It is not a way to take back a write that reads fine. A snapshot that has
absorbed the write keeps it. And if the write is not the catalog's newest, a
read in flight can still save a snapshot with it, and a sample computed with
it is served until the catalog's next write: a catalog's state is identified
by its newest tsSeq alone. After a removal, the write's handle can commit it
again.

**`DeleteCatalog`** removes the log and the snapshot records in one step. A
read in flight cannot bring the catalog back with a late snapshot: the write
it stops at is gone. The catalog may be written again at once, from an empty
document; its tsSeq allocator stays, so the new writes sort after everything
from before the delete. A handle from before the delete can still be
notified, and its write then lands in the new catalog: the objects stay, and
a handle does not expire.

**`IterateSnaps`** is for backups: each `snap.URI` is a complete locator.
No key lists the catalogs, so it walks the Redis keyspace with `SCAN`: the
cost is in proportion to every key of the DB, and a catalog can be yielded
twice while Redis rehashes. A catalog without a snapshot is not yielded.

### Collect

Every delta entry, delta object and snapshot object stays where it landed
until the program calls `Collect` for the catalog. Left alone, the index and
the bucket grow with history: correct, since a read touches only the live
snapshot and the deltas after it, but not free.

```go
keep := lake.Keep{Snaps: 2, Window: 7 * 24 * time.Hour} // what lake.Keep{} means

list, err := client.Collectable(ctx, "acme/c42/orders", keep) // lists, deletes nothing
// list.Line, list.Deltas (TsSeq, URI), list.Snaps (StopTsSeq, URI)

res, err := client.Collect(ctx, "acme/c42/orders", keep) // deletes what Collectable lists
// res.Deltas, res.Snaps, res.Failed
```

**Where the cut is made.** Every snapshot is a line that is safe to cut at:
it holds every write up to its stop, so nothing before it is needed to read
the catalog. `Collect` cuts at the last line that leaves enough behind it:
the newest snapshot that is both

- the `Snaps`-th newest or an older one, so that many snapshots stay,
  whatever their age. At least 1; the default is 2. Snapshots are counted
  by the write they stop at: one saved twice — by two processes with
  different snapshot targets — counts once, and both copies stay;
- from before `Window`: it stops more than the window back from now. The
  window is a `time.Duration` of any length from a second up: `time.Minute`,
  `time.Hour`, thirty days, counted in whole seconds and rounded up. The
  default is seven days, and anything below a second means the default — a
  bare `60` is sixty nanoseconds in Go, not sixty seconds.

Dead is every snapshot record and every delta entry **before the line, by
tsSeq**, with the object it names. The line's snapshot stays, and so does
everything after it.

So no write is lost; every kept snapshot can still be brought up to date
from the deltas after it; and everything from inside the window can be
replayed from a snapshot older than the window. A catalog with fewer
snapshots than `Snaps`, or with none from before the window, has nothing
dead: old deltas stay until a snapshot that holds them has aged past the
window.

Two snapshots, at 15:26:30 and 15:27:30, and it is 17:26:30:

```
Keep{Snaps: 1, Window: 5 * time.Minute}   the line is the snapshot of 15:27:30
    dead: the snapshot of 15:26:30 and every delta before the line's tsSeq
    kept: the snapshot of 15:27:30, the write it stops at, every later write

Keep{Snaps: 2, Window: 5 * time.Minute}   the line is the snapshot of 15:26:30
    dead: every delta before it          kept: both snapshots

Keep{Snaps: 1, Window: 3 * time.Hour}     no snapshot is from before the window
    dead: nothing
```

On a catalog in daily use the newest snapshots are from today, so the window
decides: the line is the newest snapshot older than the window, and from
there on everything is kept, superseded snapshots included. That is a record
of how the catalog changed, and it costs only object storage.

Times are those of tsSeqs — a snapshot's is that of the write it stops at,
not of when its file was made — and now is the clock of Redis, which issues
them. Both lists come from the index alone: no bucket is listed, and a file
the index does not name is never touched.

**Objects first, the index after.** `Collect` deletes an object and only
then the entry that names it. "The object does not exist" counts as deleted.
Any other failure keeps the entry, is counted in `Failed`, and makes
`Collect` return an error after it has gone through the rest; the next run
tries again. Backends must implement `storage.Deleter`, and on OSS the
credentials need permission to delete.

**What to know before running it**

- *After a `Collect`, the snapshot cut at is the only copy* of the history
  before it. Keep snapshots in storage as durable as the bodies. With two
  kept, losing the live one's file costs a replay, not the catalog.
- *A read in flight can fail once.* A read that listed the catalog under a
  snapshot older than the line may find its deltas gone. It returns an error
  — never the document without those writes — and the next read succeeds.
  With two snapshots kept this takes two new snapshots within one read. With
  one kept and a window of minutes it takes only two overlapping reads of a
  catalog whose last write is older than the window: **with a short window,
  keep at least two.**
- *The window is also how long a handle may be notified again.* A retry that
  arrives after its entry was collected is committed as a new write whose
  object is gone: a poison delta, which fails every read of the catalog
  until it is removed with `RemoveDelta`. Keep the window longer than any
  client retries a notify — minutes are not enough for a queue that
  redelivers after an hour.
- *Not collected:* the object of a delta removed with `RemoveDelta`, the
  objects of a catalog removed with `DeleteCatalog`, uploads that were never
  notified, and a snapshot object whose save was never recorded. Nothing in
  the index names them.
- *A run that is stopped leaves its last deletes indexed* (known and
  accepted). Objects are deleted first and their entries removed from the
  index after; a `Collect` whose context ends in between has deleted the
  objects and not the entries. They are below the line, so no read asks for
  them, and the next run finds the objects gone and removes the entries.
- *One run may leave a superseded snapshot for the next* (known and
  accepted). Entries are read 1000 at a time, each page after the last
  score of the one before. Two records of one stop — saved by two processes
  to two places — share a score, and when a page ends between them the
  second is collected by the next run. Nothing that should stay is deleted.

**Running it.** A nightly pass over every catalog that has a snapshot:

```go
_ = client.IterateSnaps(ctx, func(catalog string, _ lake.SnapInfo) bool {
    res, err := client.Collect(ctx, catalog, lake.Keep{})
    if err != nil || res.Deltas+res.Snaps > 0 {
        log.Printf("lake collect %s: %+v err=%v", catalog, res, err)
    }
    return true
})
```

`Collect` works in the caller's goroutine, one object at a time. Catalogs
are independent, so collect several at once from goroutines of your own; run
one `Collect` at a time per catalog, and not alongside its `DeleteCatalog`.

## 📖 Reference

### Catalog names

One or more segments joined by a single `/`, at most 128 bytes,
case-sensitive. A segment is `\.?[a-zA-Z0-9_][a-zA-Z0-9_-]*`: ASCII letters,
digits, `_` and `-`, optionally one `.` in front (`.common`). There is no
`.` anywhere else, so no segment looks like a file — a catalog's files
(`users/1700000000_5.snap`) sit beside the folders of the catalogs below it
(`users/orders/`). The charset needs no escaping in a Redis key or an object
path, so the name is used in both exactly as written. Sample indicators
follow the same rules.

Segments mean whatever the application decides. A common layout is
`tenant/entity/field` — `acme/c42/orders`, `_common/c42/profile` — which
splits one entity across catalogs that are written, snapshotted and sampled
independently. There is no relation between `a` and `a/b`.

### Field paths

- Start with `/`, do not end with `/`; `/` alone is the whole document.
- A segment is `[a-zA-Z_$][a-zA-Z0-9_$.-]*`: a letter, `_` or `$`, then
  letters, digits, `_`, `$`, `.` and `-`.
- `/` is the only separator. `/a.b` is the member named `a.b`; `/a/b` is the
  member `b` of the member `a`. They are two different places, as in a JSON
  Pointer (RFC 6901).
- No segment starts with a digit: a path never addresses an element of an
  array, and `/items/0` would read as if it did.
- At most 512 bytes.

### Object paths

```
{catalog}/{uuid}.dat          # a delta
{catalog}/{stopTsSeq}.snap    # a snapshot
```

Nothing is hashed or encoded, so a bucket can be browsed by catalog. Each
entry records the full URI `provider://bucket/path`, and reads fetch that URI
rather than derive a path: a catalog's bodies may span buckets and
providers.

**A shard, when a write asks for one.** Object stores partition a bucket by
key order, and OSS's advice for more than 2,000 requests per second on one
partition is a short hash at the very front of the key. A write gets one by
setting `WriteRequest.Shard`: the first four hex digits of its MD5, then
`~`, go in front of the path.

```
WriteRequest{Catalog: "acme/c42/orders", Shard: "c42", ...}

e853~/acme/c42/orders/{uuid}.dat          # md5("c42") begins with e853
e853~/acme/c42/orders/{stopTsSeq}.snap    # the snapshot that stops at that write
```

- The catalog is still `acme/c42/orders`: its name, its Redis keys and every
  call that takes it are unchanged. Only writers set a shard; a snapshot is
  stored under the prefix of the write it stops at, so readers are told
  nothing.
- The `~` tells a shard from a catalog: `2024` and `cafe` are catalog
  segments too, and no catalog segment holds a `~`.
- Give every write of a catalog the same shard — the company code, say — or
  its objects end up under several prefixes. Reads and `Collect` do not
  mind, since they go by the recorded URIs, but the bucket can then no
  longer be browsed by catalog.
- Without a shard nothing changes, and at a few requests per second it buys
  nothing.

### Redis keys

```
lake3:d:{catalog}    ZSet    the delta log
  score  = timestamp + seqid/1e6    (1700000000.000123 is tsSeq 1700000000_123)
  member = uri                      (the delta's object, nothing else)
  A handle notified again has the same uri: finding it in the log is how a
  retry is known, and what makes two notifies the same write.

lake3:s:{catalog}    ZSet    every snapshot saved for the catalog
  score  = that of the delta the snapshot stops at
  member = uri                      (the snapshot's object, nothing else)
  The highest score is the live snapshot. The others stay until Collect.

lake3:seq:{catalog}  String  the tsSeq allocator: the last one issued (7-day TTL)
  Each allocation is floored by this, by the live snapshot's stop and by the
  newest delta, so a Redis clock that steps back can never issue a tsSeq
  twice or one that sorts below the snapshot. DeleteCatalog leaves it.

lake3:m:{indicator}  Hash    the sample memo: field = the key as JSON
  value   = {"v": version, "d": data}
  version = "{catalog}@{newest tsSeq}" of every input, comma-joined

lake3:providers      Hash    provider settings, if lake.Providers is used
  field = the provider's name; value = {"type": …, and what that type needs}
  Written by you, read by Lake once at start. Never written by Lake.

lake3:c:{namespace}:{path}  String  a cached object, if cached.NewRedisCache is used
  namespace = "{provider}/{bucket}"; value = the object's bytes; TTL = the cache's
  In the Redis given to the cache, which need not be the index's.
```

### Events

```go
client.Use(func(catalog, event string, attrs map[string]any) {
    log.Printf("[lake] %s %s %v", catalog, event, attrs)
})
```

| Event | Attrs |
|-------|-------|
| `List` / `BatchList` / `Read` / `DeleteCatalog` | — |
| `WriteNotify` | `uri` |
| `RemoveDelta` | `tsSeq` |
| `Sample` | `indicator`, `key`; once per key, with an empty catalog |
| `SampleCacheError` | `indicator`, `key`, `op`, `err`: the memo write failed; the value is still returned |
| `SnapshotError` | `stop`, `err`: the asynchronous save failed |
| `Collect` | `deltas`, `snaps`, `failed`: at the end of a `Collect`, unless the catalog had no snapshot to cut at and so nothing to consider |

Operation events fire at the start, before validation, so a handler sees
every attempt. For tracing, instrument the Redis and storage clients you
pass in; Lake does not depend on OpenTelemetry.

### What each path costs

The log is in object storage, the derived values are in Redis, and a value
is invalidated by the log's own version. So the paths a service runs all the
time touch no object storage:

| Path | Cost |
|------|------|
| Commit (`WriteNotify`) | one Redis Lua call; about 13,000 per second on one connection to a local Redis (`BenchmarkNotify`) |
| `Sample` on a hit, `Batch` of any size | two Redis round-trips |
| Recompute, the first read after a change | the snapshot + the deltas since it, then the loader |

- The recompute is lazy: a catalog nobody reads is never recomputed, and
  nothing recomputes on a write. The first reader after a change pays, and
  two processes may both pay.
- Snapshots bound the recompute: at most about `WithSnapMinDeltas` deltas
  are fetched, never the whole history. The loader still runs over the whole
  document.
- Samples are priced as Redis memory: `size(T) × keys × indicators`.

## 🚧 Limitations

Chosen trade-offs, stated plainly: changing one is a design change, not a
bug fix. The limits of a single call are stated with that call above; these
belong to the design as a whole.

- **The index cannot be rebuilt from object storage.** A delta's object
  carries its catalog in its path, and its field path and merge type as
  metadata, but not its tsSeq, nor whether it was ever committed. Lose the
  index and the order of the writes after each catalog's newest snapshot is
  gone; the snapshot itself is the whole document as of the stop in its file
  name. Persist the index and back it up like a database.
- **One Redis primary takes every commit.**
- **A catalog is one JSON document, always read whole**: no projection, no
  range read, no streaming, and a snapshot uploads all of it. Split a large
  entity into several catalogs.
- **Field paths address object members only.** No array element, and no key
  that starts with a digit or has a character other than letters, digits,
  `_`, `$`, `.` and `-`: write its parent instead.
- **Objects are not looked at when committed.** `WriteNotify` neither
  fetches the object nor checks that it exists. An invalid, empty or missing
  body fails every read of the catalog until `RemoveDelta`. A write under
  a value that is not an object (`/tags/x` where `/tags` is an array, a
  string, a number or `null`) silently replaces that value by an object.
- **A delta is its object's body and metadata together.** Where the write
  goes and how it merges is in the metadata and nowhere else. An upload
  through the presigned URL always has it; an object put there another way,
  or copied by a tool that drops user metadata, fails every read of its
  catalog like any other unusable delta. (A server-side copy keeps metadata
  by default on OSS and S3; a download and re-upload does not.)
- **A bucket that holds deltas must never have had versioning turned on.**
  What makes a delta's body final is the upload URL's
  `x-oss-forbid-overwrite`, and OSS ignores that header on a bucket whose
  versioning is enabled or suspended: whoever holds the URL can then upload
  another body until it expires, and the write changes after it was
  committed. Lake does not look at the bucket's settings.
- **OSS's default public host is closed to newer accounts in mainland
  China.** Since 2025-03-20 OSS refuses uploads, downloads and deletes at
  `oss-{region}.aliyuncs.com` with `PublicEndpointForbidden` for accounts
  that activated OSS from that day on and buckets in mainland regions; it
  asks for a custom domain bound to the bucket, which this backend does not
  take. Such an account can use it only where Lake reaches the internal host
  (see [Storage](#storage)), and its upload URLs do not work.
- **Stored data is trusted.** A snapshot altered behind Lake's back yields a
  wrong document without an error, and the next snapshot is built on it.
- **No transaction across catalogs, no conditional write.** Order is notify
  order, in seconds of the Redis clock: a tsSeq says when a write was
  committed, not when its body was produced.
- **A sample's inputs are not one consistent cut.** Each catalog is observed
  atomically, the set is not: a sample over two catalogs may combine states
  a few milliseconds apart. The recorded version is exact, so the next call
  recomputes if either moved.
- **No authentication or authorization, no upload size limit, no encryption
  or compression.** Each belongs to the layer in front of Lake or to the
  object store.
- **No background repair.** A failed snapshot save is retried by the next
  read; an upload that is never notified stays in the bucket.
- **The directory cache has no size limit**, only a window per catalog and
  the `Sweep` you call.
- **Object paths carry a hash only when a write asks for one.** Otherwise
  all objects of a catalog share its name as their key prefix. Where the
  request rate calls for a hashed prefix, set `WriteRequest.Shard`: see
  [Object paths](#object-paths).

## 🧪 Testing

```bash
go test -count=1 -race ./...
```

Integration tests need a Redis at `127.0.0.1:6379`
(`docker run --rm -d -p 6379:6379 redis:7-alpine`) or at
`LAKE_TEST_REDIS_ADDR=host:port`, and are skipped without one. They use
their own key prefix and delete only their own keys, so a Redis that holds
other data is safe. The one exception is opt-in: with
`LAKE_TEST_SCRIPT_FLUSH=1` a test issues a server-wide `SCRIPT FLUSH`.

No test reaches a real object store unless you point one at it. This one
uploads through a presigned URL and reads the object back with its metadata,
which is what a delta relies on; it writes one object under `lake-selftest/`
and deletes it:

```bash
LAKE_TEST_OSS_REGION=cn-hangzhou LAKE_TEST_OSS_BUCKET=my-bucket \
LAKE_TEST_OSS_ACCESS_KEY=... LAKE_TEST_OSS_SECRET_KEY=... \
go test ./storage/oss -run RealBucket -v
```

## 🔄 Migrating from v2

v3 is not compatible with v2, in API or in stored data: flush and
repopulate.

- **Module path** `…/lake/v2` → `…/lake/v3`.
- **Construction**: `NewLake(metaUrl, opts)` and the Redis `lake.setting` →
  `New(rdb, resolve, opts)`. Settings in Redis are optional now, and hold
  providers only: see `lake.Providers`.
- **Writes**: `Write(body)` → `NewWriteHandle`, your own PUT, `WriteNotify`.
  `WriteRequest` gains `Provider` and `Bucket`.
- **Removed**: RFC 6902, `WriteRequest.Meta`, the File API, `AllSnaps` (use
  `IterateSnaps`), `MotionSample` (use `NewSampler`), `ClearHistory` (use
  `Collect`).

## 📄 License and links

MIT — see [LICENSE](LICENSE).
[GitHub](https://github.com/hkloudou/lake) ·
[Issues](https://github.com/hkloudou/lake/issues) ·
[v2 branch](https://github.com/hkloudou/lake/tree/v2)
