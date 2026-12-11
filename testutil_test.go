package lake

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/mem"
	"github.com/redis/go-redis/v9"
)

// beginWrite mints a handle the way an API server would: NewWriteHandle
// through the Client's own Resolver.
func beginWrite(c *Client, req WriteRequest, opts ...WriteOption) (*WriteHandle, error) {
	return NewWriteHandle(context.Background(), req, c.resolve, opts...)
}

// upload plays the client's part: PUT body at the handle's URI, with the
// headers the handle carries (tests have no HTTP; the mem store is written
// directly at the key the URI names). The headers are what gives the object
// its metadata, as with a real presigned upload.
func upload(store *mem.Store, h *WriteHandle, body string) error {
	_, bucket, key, err := objkey.ParseURI(h.URI)
	if err != nil {
		return err
	}
	return store.Bucket(bucket).PutWithMeta(context.Background(), key, []byte(body), h.Upload.Headers)
}

// putDelta stores a delta object the way an upload would leave it: the body,
// with the write's field path and merge type as its metadata.
func putDelta(store *mem.Store, bucket, key, path string, mt MergeType, body string) error {
	return store.Bucket(bucket).PutWithMeta(context.Background(), key, []byte(body), deltaMeta(path, mt))
}

func deltaMeta(path string, mt MergeType) map[string]string {
	return map[string]string{metaPath: path, metaMergeType: strconv.Itoa(int(mt))}
}

// presignBucket gives a mem bucket a presigner, so NewWriteHandle works
// against the in-memory backend. The "headers" it hands out are the metadata
// as they are, and upload stores them with the object.
type presignBucket struct{ *mem.Bucket }

func (presignBucket) PresignPut(_ context.Context, _ string, opts storage.PresignOptions) (storage.PresignedUpload, error) {
	return storage.PresignedUpload{URL: "mem://upload", Method: "PUT", Headers: opts.UserMetadata}, nil
}

// liveSnap is the catalog's live snapshot as a read sees it: what List
// returns with the deltas.
func liveSnap(ctx context.Context, c *Client, catalog string) (*SnapInfo, error) {
	l := c.idx.List(ctx, catalog)
	return l.Snap, l.Err
}

// A test that reaches into Redis itself — to plant a record, or to look at
// the keys a call left — needs the Redis and the key prefix its Client was
// built with. A Client keeps neither where a test could read it, so
// testClient, which every test builds its Client with, remembers them.
var builtWith sync.Map // *Client -> builtAt

type builtAt struct {
	rdb    *redis.Client
	prefix string
}

// testClient is newClient, remembered for redisOf and keyOf.
func testClient(prefix string, rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client {
	c := newClient(prefix, rdb, resolve, opts...)
	builtWith.Store(c, builtAt{rdb, prefix})
	return c
}

// redisOf is the index Redis of a Client that testClient built.
func redisOf(c *Client) *redis.Client {
	at, _ := builtWith.Load(c)
	return at.(builtAt).rdb
}

// keyOf is the Redis key of that Client which ends in suffix:
// keyOf(c, ":d:users") is the delta log of the catalog "users".
func keyOf(c *Client, suffix string) string {
	at, _ := builtWith.Load(c)
	return at.(builtAt).prefix + suffix
}

// newMemClient wires a Client against the test Redis (DB 13, under a key
// prefix of its own that is cleaned up afterwards) and one in-memory store.
func newMemClient(t testing.TB, opts ...func(*option)) (*Client, *mem.Store, context.Context) {
	t.Helper()
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store := mem.New()
	return testClient(prefix, rdb, presignResolver(store), opts...), store, context.Background()
}

// writeDelta performs one whole write: mint the handle, upload the body,
// notify.
func writeDelta(t testing.TB, c *Client, store *mem.Store, catalog, path string, mt MergeType, body string) *WriteHandle {
	t.Helper()
	h, err := beginWrite(c, WriteRequest{
		Catalog: catalog, Path: path, MergeType: mt, Provider: "mem", Bucket: "data",
	})
	if err != nil {
		t.Fatalf("NewWriteHandle: %v", err)
	}
	if err := upload(store, h, body); err != nil {
		t.Fatalf("upload: %v", err)
	}
	if err := c.WriteNotify(context.Background(), h); err != nil {
		t.Fatalf("WriteNotify: %v", err)
	}
	return h
}

// presignResolver maps every (provider, bucket) to a presign-capable view of
// one in-memory store.
func presignResolver(store *mem.Store) storage.Resolver {
	return func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return presignBucket{store.Bucket(bucket)}, nil
	}
}

// failingResolver must never be reached: validation rejects the request first.
func failingResolver(storage.Kind, string, string) (storage.Storage, error) {
	panic("resolver must not be called for an invalid request")
}

// Integration tests talk to a developer's real Redis — 127.0.0.1:6379 unless
// LAKE_TEST_REDIS_ADDR points elsewhere (devcontainers, docker-compose hosts).
// To stay non-destructive they NEVER FlushDB: each test uses a unique key
// prefix (testPrefix) and registers cleanupKeys to delete only its own keys.
// Whatever else lives in that logical DB is left untouched.

var testRedisAddr = testRedisAddrFromEnv()

func testRedisAddrFromEnv() string {
	if a := os.Getenv("LAKE_TEST_REDIS_ADDR"); a != "" {
		return a
	}
	return "127.0.0.1:6379"
}

// redisTestDB returns a client to the given logical DB, or skips when Redis is
// unreachable. It registers Close on cleanup but never flushes the DB.
// MaxRetries -1 / DialerRetries 1 disable go-redis's command and dial retry
// loops so the skip probe fails fast when Redis is absent (with defaults,
// every probe would burn its full 500ms context across ~19 call sites).
func redisTestDB(t testing.TB, db int) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: testRedisAddr, DB: db, DialTimeout: 200 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		t.Skipf("redis not reachable, skipping integration test: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// testPrefix is a Redis key prefix unique to this test and process, so parallel
// runs and leftover keys from a crashed run never collide.
func testPrefix(t testing.TB) string {
	return fmt.Sprintf("laketest_%d_%s", os.Getpid(), strings.ReplaceAll(t.Name(), "/", "_"))
}

// waitFor polls cond up to ~2s, returning true once it holds. Use it to drain a
// fire-and-forget goroutine (e.g. the async snapshot save a Read triggers)
// before the test's cleanup runs, so no key is written after cleanup.
func waitFor(cond func() bool) bool {
	for i := 0; i < 100; i++ {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return cond()
}

// cleanupKeys registers a t.Cleanup that SCAN+DELs every key matching each
// pattern on rdb — targeted, non-destructive (no FlushDB).
func cleanupKeys(t testing.TB, rdb *redis.Client, patterns ...string) {
	t.Cleanup(func() {
		ctx := context.Background()
		for _, pat := range patterns {
			var cursor uint64
			for {
				keys, next, err := rdb.Scan(ctx, cursor, pat, 256).Result()
				if err != nil {
					break
				}
				if len(keys) > 0 {
					rdb.Del(ctx, keys...)
				}
				if next == 0 {
					break
				}
				cursor = next
			}
		}
	})
}

// memResolver returns a storage.Resolver backed by one in-memory Store (every
// provider/bucket shares it). Enough for tests that don't presign or that
// drive storage directly.
func memResolver() storage.Resolver {
	st := mem.New()
	return func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
		return st.Bucket(bucket), nil
	}
}

// newTestClientRDB builds a Client on the given index Redis with the key
// prefix "test" and an in-memory storage resolver.
func newTestClientRDB(rdb *redis.Client) *Client {
	return testClient("test", rdb, memResolver())
}

// newTestClient builds a test Client pointed at a Redis addr (often
// unreachable, to exercise error paths) with a 200ms dial timeout and both
// go-redis retry loops disabled so error-path tests fail fast: MaxRetries -1
// stops command retries (3 with backoff by default), and DialerRetries 1
// allows exactly one dial attempt — 0 and negatives mean "use default 5",
// each retry adding a 100ms backoff.
func newTestClient(addr string) *Client {
	return newTestClientRDB(redis.NewClient(&redis.Options{
		Addr:          addr,
		DialTimeout:   200 * time.Millisecond,
		MaxRetries:    -1,
		DialerRetries: 1,
	}))
}

// unreachableRedis is a closed-port addr: any Redis op against it fails fast
// (200ms dial timeout), so tests can exercise validation / event-emission /
// early-return paths that run before — or regardless of — the Redis call.
const unreachableRedis = "127.0.0.1:1"

// newDeadClient builds a Client whose index Redis is unreachable. It is the
// single constructor for the many tests that only need an initialized Client
// to reach a non-Redis code path (validation, emitted events, flight wiring).
func newDeadClient(t *testing.T) *Client {
	t.Helper()
	return newTestClient(unreachableRedis)
}

// newDeadClientOpts is newDeadClient for tests that need a custom resolver
// and/or client options (e.g. a failing snap target) instead of the plain
// mem-backed default.
func newDeadClientOpts(t *testing.T, resolve storage.Resolver, opts ...func(*option)) *Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: unreachableRedis, DialTimeout: 200 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
	t.Cleanup(func() { _ = rdb.Close() })
	return testClient("test", rdb, resolve, opts...)
}

// Each public API that takes a catalog must reject invalid names *before*
// touching Redis or storage. Tests use newDeadClient (unreachable Redis): a valid
// catalog surfaces a connection error, an invalid catalog must surface a
// validation error first.

func isValidationErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "invalid catalog")
}

var errIntentional = errors.New("intentional")
