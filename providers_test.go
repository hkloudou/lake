package lake

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/mem"
	"github.com/redis/go-redis/v9"
)

// memType 是测试用的 provider 类型。它打开内存存储，统计自己被要求打开了
// 多少次，并在其设置要求失败时失败。
func memType(store *mem.Store, opens *int) storage.ProviderType {
	return storage.ProviderType{Name: "mem", Open: func(settings []byte) (func(string) storage.Storage, error) {
		*opens++
		var s struct {
			Fail string `json:"fail"`
		}
		_ = json.Unmarshal(settings, &s)
		if s.Fail != "" {
			return nil, errors.New(s.Fail)
		}
		return func(bucket string) storage.Storage { return presignBucket{store.Bucket(bucket)} }, nil
	}}
}

// providersTest 给测试一组它自己的 Redis 键，并写入它指定的 provider 设置。
func providersTest(t *testing.T, settings map[string]string) (*redis.Client, string, context.Context) {
	t.Helper()
	rdb, prefix, ctx := redisTestDB(t, 13), testPrefix(t), context.Background()
	cleanupKeys(t, rdb, prefix+":*")
	for name, s := range settings {
		if err := rdb.HSet(ctx, prefix+":providers", name, s).Err(); err != nil {
			t.Fatal(err)
		}
	}
	return rdb, prefix, ctx
}

// TestProviders_RedisFirstCustomAfter：hash 里有的名字按它的设置打开，
// 自定义 resolver 永远不会被问到它，即使自定义 resolver 能回答；其他每个
// 名字都原样交给自定义 resolver。如果某个 provider 的类型没有提供给程序，
// 那么请求它时会报错，而且只在那时报错。这些设置只读取一次、只打开一次。
func TestProviders_RedisFirstCustomAfter(t *testing.T) {
	rdb, prefix, ctx := providersTest(t, map[string]string{
		"shared":  `{"type":"mem"}`,
		"archive": `{"type":"mem","region":"elsewhere"}`,
		"foreign": `{"type":"s3","endpoint":"another program's"}`,
	})
	store, opens := mem.New(), 0
	var asked []string
	custom := func(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
		asked = append(asked, kind.String()+" "+provider+" "+bucket)
		if provider != "local" {
			return nil, errors.New("custom: unknown provider " + provider)
		}
		return mem.New().Bucket(bucket), nil
	}
	resolve, err := providers(ctx, rdb, prefix, custom, memType(store, &opens))
	if err != nil {
		t.Fatal(err)
	}
	if opens != 2 {
		t.Fatalf("the two providers of the given type were opened %d times, want once each", opens)
	}

	for range 3 {
		st, err := resolve(storage.Delta, "shared", "data")
		if err != nil {
			t.Fatalf("resolve shared: %v", err)
		}
		if err := st.Put(ctx, "users/x.dat", []byte("1")); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := store.Bucket("data").Get(ctx, "users/x.dat"); err != nil || string(got) != "1" {
		t.Fatalf("the provider from Redis did not write to its store: %q, %v", got, err)
	}
	if len(asked) != 0 || opens != 2 {
		t.Fatalf("custom was asked %v and the type opened %d times; a name in the hash is settled there, once", asked, opens)
	}

	if _, err := resolve(storage.Snap, "local", "snaps"); err != nil {
		t.Fatalf("resolve local: %v", err)
	}
	if _, err := resolve(storage.Delta, "nowhere", "b"); err == nil || !strings.Contains(err.Error(), "custom: unknown provider nowhere") {
		t.Fatalf("resolve nowhere = %v, want the custom resolver's own error", err)
	}
	if want := []string{"snap local snaps", "delta nowhere b"}; !equalStrings(asked, want) {
		t.Fatalf("custom was asked %v, want %v", asked, want)
	}

	if _, err := resolve(storage.Delta, "foreign", "b"); err == nil || !strings.Contains(err.Error(), `type "s3"`) || len(asked) != 2 {
		t.Fatalf("resolve foreign = %v (custom asked %d times); want an error naming the type, and custom left alone", err, len(asked))
	}

	// 没有自定义 resolver 时，hash 之外的名字无处可去。
	only, err := providers(ctx, rdb, prefix, nil, memType(store, &opens))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := only(storage.Delta, "local", "b"); err == nil || !strings.Contains(err.Error(), `unknown provider "local"`) {
		t.Fatalf("resolve local with no custom resolver = %v", err)
	}
	if _, err := only(storage.Delta, "shared", "data"); err != nil {
		t.Fatalf("resolve shared with no custom resolver: %v", err)
	}
}

func equalStrings(a, b []string) bool {
	return strings.Join(a, "\n") == strings.Join(b, "\n")
}

// TestProviders_NothingInRedis：完全没有设置时，每个名字都归自定义
// resolver，Providers 就是前面多了一步的自定义 resolver。
func TestProviders_NothingInRedis(t *testing.T) {
	rdb, prefix, ctx := providersTest(t, nil)
	store := mem.New()
	resolve, err := providers(ctx, rdb, prefix, presignResolver(store))
	if err != nil {
		t.Fatal(err)
	}
	st, err := resolve(storage.Delta, "mem", "data")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := st.(storage.Presigner); !ok {
		t.Fatalf("resolve = %T, want what the custom resolver returns", st)
	}
}

// TestProviders_BadSettingsFailAtOnce：所有进程共用的设置不能悄悄地出错。
// 不是 JSON 的、没有指明类型的、名字无法出现在任何 URI 里的，或者无法被其
// 类型打开的设置，都会让 Providers 本身失败，并指明是哪个 provider——而且
// 不重复设置里的任何内容，因为其中含有凭据。
func TestProviders_BadSettingsFailAtOnce(t *testing.T) {
	const secret = "TOP-SECRET-KEY"
	for name, tc := range map[string]struct{ field, settings, want string }{
		"not JSON":         {"oss", `{"type":"mem","secretKey":"` + secret + `"`, `settings of "oss"`},
		"no type":          {"oss", `{"secretKey":"` + secret + `"}`, `settings of "oss"`},
		"not an object":    {"oss", `"mem"`, `settings of "oss"`},
		"cannot open":      {"oss", `{"type":"mem","fail":"no such endpoint","secretKey":"` + secret + `"}`, `open "oss" (type mem): no such endpoint`},
		"an unusable name": {"a/b", `{"type":"mem"}`, "invalid storage provider"},
	} {
		t.Run(name, func(t *testing.T) {
			rdb, prefix, ctx := providersTest(t, map[string]string{tc.field: tc.settings})
			opens := 0
			_, err := providers(ctx, rdb, prefix, presignResolver(mem.New()), memType(mem.New(), &opens))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Providers = %v, want an error with %q", err, tc.want)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the error repeats the settings: %v", err)
			}
		})
	}
}

// TestProviders_Misuse：程序自己弄错的地方同样是错误。
func TestProviders_Misuse(t *testing.T) {
	ctx, opens := context.Background(), 0
	if _, err := Providers(ctx, nil, nil); err == nil {
		t.Error("a nil Redis client was accepted")
	}
	rdb, prefix, _ := providersTest(t, nil)
	for name, types := range map[string][]storage.ProviderType{
		"no name":     {{Open: memType(mem.New(), &opens).Open}},
		"no Open":     {{Name: "mem"}},
		"given twice": {memType(mem.New(), &opens), memType(mem.New(), &opens)},
	} {
		if _, err := providers(ctx, rdb, prefix, nil, types...); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestProviders_AWholeWriteAndRead：一个只知道 Redis 地址和自己所支持的
// 类型的程序，通过 hash 指明的 provider 写入和读取——delta 在一个 provider
// 上，快照在另一个上。
func TestProviders_AWholeWriteAndRead(t *testing.T) {
	rdb, prefix, ctx := providersTest(t, map[string]string{
		"hot":  `{"type":"mem"}`,
		"cold": `{"type":"mem"}`,
	})
	store, opens := mem.New(), 0
	resolve, err := providers(ctx, rdb, prefix, nil, memType(store, &opens))
	if err != nil {
		t.Fatal(err)
	}
	c := testClient(prefix, rdb, resolve, WithSnapTarget("cold", "snaps"))

	h, err := NewWriteHandle(ctx, WriteRequest{
		Catalog: "acme/c42/orders", Path: "/", MergeType: MergeTypeRFC7396, Provider: "hot", Bucket: "data",
	}, resolve)
	if err != nil {
		t.Fatalf("NewWriteHandle: %v", err)
	}
	if !strings.HasPrefix(h.URI, "hot://data/acme/c42/orders/") {
		t.Fatalf("URI = %s", h.URI)
	}
	if err := upload(store, h, `{"a":1}`); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteNotify(ctx, h); err != nil {
		t.Fatalf("WriteNotify: %v", err)
	}
	if got, err := ReadString(ctx, c.List(ctx, "acme/c42/orders")); err != nil || got != `{"a":1}` {
		t.Fatalf("read = %s, %v", got, err)
	}
	var snap *SnapInfo
	if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, "acme/c42/orders"); return snap != nil }) {
		t.Fatal("no snapshot was saved")
	}
	if !strings.HasPrefix(snap.URI, "cold://snaps/acme/c42/orders/") || !exists(store, snap.URI) {
		t.Fatalf("snapshot = %s; want it at the snapshot target, through the same settings", snap.URI)
	}
}
