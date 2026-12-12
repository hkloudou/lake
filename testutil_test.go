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

// beginWrite 像 API 服务器那样签发一个 handle：通过 Client 自己的 Resolver
// 调用 NewWriteHandle。
func beginWrite(c *Client, req WriteRequest, opts ...WriteOption) (*WriteHandle, error) {
	return NewWriteHandle(context.Background(), req, c.resolve, opts...)
}

// upload 扮演客户端的角色：把 body PUT 到 handle 的 URI 上，带上 handle 携带
// 的请求头（测试里没有 HTTP；直接在 URI 指明的键上写入 mem 存储）。正是这些
// 请求头给了对象元数据，和真实的预签名上传一样。
func upload(store *mem.Store, h *WriteHandle, body string) error {
	_, bucket, key, err := objkey.ParseURI(h.URI)
	if err != nil {
		return err
	}
	return store.Bucket(bucket).PutWithMeta(context.Background(), key, []byte(body), h.Upload.Headers)
}

// putDelta 按一次上传会留下的样子存入一个 delta 对象：body，加上作为其
// 元数据的这次写入的字段路径和合并类型。
func putDelta(store *mem.Store, bucket, key, path string, mt MergeType, body string) error {
	return store.Bucket(bucket).PutWithMeta(context.Background(), key, []byte(body), deltaMeta(path, mt))
}

func deltaMeta(path string, mt MergeType) map[string]string {
	return map[string]string{metaPath: path, metaMergeType: strconv.Itoa(int(mt))}
}

// presignBucket 让 mem bucket 也能预签名，这样 NewWriteHandle 就能在内存
// 后端上工作。它给出的“请求头”就是原样的元数据，upload 把它们和对象一起
// 存下来。
type presignBucket struct{ *mem.Bucket }

func (presignBucket) PresignPut(_ context.Context, _ string, opts storage.PresignOptions) (storage.PresignedUpload, error) {
	return storage.PresignedUpload{URL: "mem://upload", Method: "PUT", Headers: opts.UserMetadata}, nil
}

// liveSnap 是一次读取所看到的 catalog 当前快照：List 随 delta 一起返回的
// 那个。
func liveSnap(ctx context.Context, c *Client, catalog string) (*SnapInfo, error) {
	l := c.idx.List(ctx, catalog)
	return l.Snap, l.Err
}

// 直接操作 Redis 的测试——为了埋入一条记录，或查看某次调用留下的键——需要
// 知道它的 Client 是用哪个 Redis、哪个键前缀构建的。Client 并不把这两样放在
// 测试能读到的地方，所以每个测试用来构建 Client 的 testClient 会记下它们。
var builtWith sync.Map // *Client -> builtAt

type builtAt struct {
	rdb    *redis.Client
	prefix string
}

// testClient 就是 newClient，同时为 redisOf 和 keyOf 记下它。
func testClient(prefix string, rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client {
	c := newClient(prefix, rdb, resolve, opts...)
	builtWith.Store(c, builtAt{rdb, prefix})
	return c
}

// redisOf 是 testClient 构建的某个 Client 的索引 Redis。
func redisOf(c *Client) *redis.Client {
	at, _ := builtWith.Load(c)
	return at.(builtAt).rdb
}

// keyOf 是那个 Client 的以 suffix 结尾的 Redis 键：
// keyOf(c, ":d:users") 是 catalog "users" 的 delta 日志。
func keyOf(c *Client, suffix string) string {
	at, _ := builtWith.Load(c)
	return at.(builtAt).prefix + suffix
}

// newMemClient 把一个 Client 接到测试 Redis（DB 13，使用自己的键前缀，事后
// 会清理）和一个内存存储上。
func newMemClient(t testing.TB, opts ...func(*option)) (*Client, *mem.Store, context.Context) {
	t.Helper()
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store := mem.New()
	return testClient(prefix, rdb, presignResolver(store), opts...), store, context.Background()
}

// writeDelta 完成一次完整的写入：签发 handle、上传 body、notify。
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

// presignResolver 把每个 (provider, bucket) 都映射到同一个内存存储的一个
// 支持预签名的视图。
func presignResolver(store *mem.Store) storage.Resolver {
	return func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return presignBucket{store.Bucket(bucket)}, nil
	}
}

// failingResolver 绝不应被调用到：校验会先拒绝请求。
func failingResolver(storage.Kind, string, string) (storage.Storage, error) {
	panic("resolver must not be called for an invalid request")
}

// 集成测试连接的是开发者真实的 Redis——默认是 127.0.0.1:6379，除非
// LAKE_TEST_REDIS_ADDR 指向别处（devcontainer、docker-compose 主机）。
// 为了不造成破坏，它们绝不 FlushDB：每个测试使用唯一的键前缀（testPrefix），
// 并注册 cleanupKeys，只删除自己的键。那个逻辑 DB 里的其他任何东西都原样
// 不动。

var testRedisAddr = testRedisAddrFromEnv()

func testRedisAddrFromEnv() string {
	if a := os.Getenv("LAKE_TEST_REDIS_ADDR"); a != "" {
		return a
	}
	return "127.0.0.1:6379"
}

// redisTestDB 返回一个连到指定逻辑 DB 的客户端，Redis 不可达时则跳过测试。
// 它在 cleanup 里注册 Close，但绝不清空 DB。MaxRetries -1 / DialerRetries 1
// 关掉 go-redis 的命令重试循环和拨号重试循环，这样 Redis 不在时，用来决定
// 是否跳过的探测能快速失败（用默认值的话，在约 19 处调用点上，每次探测都会
// 耗尽它整整 500ms 的 context）。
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

// testPrefix 是本测试、本进程独有的 Redis 键前缀，所以并行的运行之间、以及
// 与某次崩溃的运行遗留的键之间，都不会冲突。
func testPrefix(t testing.TB) string {
	return fmt.Sprintf("laketest_%d_%s", os.Getpid(), strings.ReplaceAll(t.Name(), "/", "_"))
}

// waitFor 轮询 cond，最多约 2s，条件一成立就返回 true。用它在测试的 cleanup
// 运行之前等一个发出后不管的 goroutine 跑完（例如 Read 触发的异步快照
// 保存），这样 cleanup 之后就不会再有键被写入。
func waitFor(cond func() bool) bool {
	for i := 0; i < 100; i++ {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return cond()
}

// cleanupKeys 注册一个 t.Cleanup，在 rdb 上对匹配每个 pattern 的所有键执行
// SCAN+DEL——有针对性、不造成破坏（不用 FlushDB）。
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

// memResolver 返回一个由单个内存 Store 支撑的 storage.Resolver（所有
// provider/bucket 共用它）。对不做预签名、或直接操作存储的测试来说足够了。
func memResolver() storage.Resolver {
	st := mem.New()
	return func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
		return st.Bucket(bucket), nil
	}
}

// newTestClientRDB 在给定的索引 Redis 上构建一个 Client，键前缀为 "test"，
// 使用内存存储的 resolver。
func newTestClientRDB(rdb *redis.Client) *Client {
	return testClient("test", rdb, memResolver())
}

// newTestClient 构建一个指向某个 Redis 地址的测试 Client（地址通常不可达，
// 用来走错误路径），拨号超时为 200ms，并关掉 go-redis 的两个重试循环，让
// 错误路径的测试快速失败：MaxRetries -1 停掉命令重试（默认 3 次，带退避），
// DialerRetries 1 只允许恰好一次拨号尝试——0 和负数表示“使用默认值 5”，
// 每次重试增加 100ms 的退避。
func newTestClient(addr string) *Client {
	return newTestClientRDB(redis.NewClient(&redis.Options{
		Addr:          addr,
		DialTimeout:   200 * time.Millisecond,
		MaxRetries:    -1,
		DialerRetries: 1,
	}))
}

// unreachableRedis 是一个端口关闭的地址：对它的任何 Redis 操作都快速失败
// （拨号超时 200ms），所以测试可以走到校验 / 事件发出 / 提前返回这些路径，
// 它们在 Redis 调用之前运行——或者不管 Redis 调用如何都会运行。
const unreachableRedis = "127.0.0.1:1"

// newDeadClient 构建一个索引 Redis 不可达的 Client。许多测试只需要一个
// 初始化好的 Client 来走到与 Redis 无关的代码路径（校验、发出的事件、flight
// 的接线），它是这些测试共用的唯一构造函数。
func newDeadClient(t *testing.T) *Client {
	t.Helper()
	return newTestClient(unreachableRedis)
}

// newDeadClientOpts 是给另一类测试用的 newDeadClient：它们需要自定义的
// resolver 和/或 Client 选项（例如一个会失败的快照目标），而不是普通的基于
// mem 的默认配置。
func newDeadClientOpts(t *testing.T, resolve storage.Resolver, opts ...func(*option)) *Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: unreachableRedis, DialTimeout: 200 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
	t.Cleanup(func() { _ = rdb.Close() })
	return testClient("test", rdb, resolve, opts...)
}

// 每个接收 catalog 的公开 API 都必须在接触 Redis 或存储*之前*拒绝无效的
// 名称。测试使用 newDeadClient（Redis 不可达）：有效的 catalog 会暴露出连接
// 错误，无效的 catalog 则必须先暴露出校验错误。

func isValidationErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "invalid catalog")
}

var errIntentional = errors.New("intentional")
