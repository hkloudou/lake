package lake

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/file"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// TestSaveSnapshot_EmitsSnapshotErrorEvent：快照保存在读取路径之外运行，
// 发出后不管，所以它的错误永远到不了调用方——SnapshotError 事件是运维人员
// 发现一个始终不工作的快照目标（凭据错误、bucket 不存在、存储宕机）的唯一
// 途径。
func TestSaveSnapshot_EmitsSnapshotErrorEvent(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return nil, errIntentional // 每次解析都失败，包括快照目标
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	spy := &spyHandler{}
	c.Use(spy.handler())

	_, err := c.saveSnapshot(context.Background(), "users", "",
		TimeSeqID{Timestamp: 1700000000, SeqID: 1}, []byte("{}"))
	if err == nil {
		t.Fatal("expected saveSnapshot error, got nil")
	}
	if !spy.seen("SnapshotError") {
		t.Fatal("SnapshotError event must be emitted when the snapshot save fails")
	}
}

// TestSaveSnapshotAsync_PanicIsContainedAndObservable：一个发生 panic（而
// 不是返回错误）的快照后端，在栈展开时会越过 saveSnapshot 的错误事件发出
// （展开期间具名的 err 是 nil）。带保护的包装函数必须既拦住这个 panic——它
// 运行在一个谁也无法 recover 的 goroutine 上——又仍然发出 SnapshotError，
// 否则一个会 panic 的快照目标将永远失败，却没有任何信号。
func TestSaveSnapshotAsync_PanicIsContainedAndObservable(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		panic("resolver boom")
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	spy := &spyHandler{}
	c.Use(spy.handler())

	// 不得让调用方 panic（调用方在这里代替那个分离出去的 goroutine）。
	c.saveSnapshotAsync("users", "", TimeSeqID{Timestamp: 1700000000, SeqID: 1}, []byte("{}"))

	if !spy.seen("SnapshotError") {
		t.Fatal("SnapshotError event must be emitted when the snapshot save panics")
	}
}

// TestSaveSnapshotAsync_SurvivesAHandlerThatPanics：一个在 SnapshotError 上
// panic 的处理函数，在这里会 panic 两次——一次是在保存失败的事件上，另一次
// 是在报告第一次 panic 的事件上。两次 panic 都不得逃出那个分离出去的
// goroutine。
func TestSaveSnapshotAsync_SurvivesAHandlerThatPanics(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return nil, errors.New("no such bucket")
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	calls := 0
	c.Use(func(_, event string, attrs map[string]any) {
		if event == "SnapshotError" {
			calls++
			_ = attrs["err"].(error) // 这个属性是字符串：这里会 panic
		}
	})

	c.saveSnapshotAsync("users", "", TimeSeqID{Timestamp: 1700000000, SeqID: 1}, []byte("{}"))

	if calls != 2 {
		t.Fatalf("handler saw %d SnapshotError events, want 2", calls)
	}
}

type countingStore struct {
	storage.Storage
	puts *atomic.Int32
}

func (s countingStore) Put(ctx context.Context, path string, data []byte) error {
	s.puts.Add(1)
	return s.Storage.Put(ctx, path, data)
}

// TestWithSnapMinDeltas：阈值为 3 时，看到快照之后有 1 个或 2 个 delta 的
// 读取什么都不上传；看到 3 个的那次读取生成快照。
func TestWithSnapMinDeltas(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")

	store := mem.New()
	var snapPuts atomic.Int32
	resolve := func(kind storage.Kind, _, bucket string) (storage.Storage, error) {
		if kind == storage.Snap {
			return countingStore{store.Bucket(bucket), &snapPuts}, nil
		}
		return presignBucket{store.Bucket(bucket)}, nil
	}
	c := testClient(prefix, rdb, resolve, WithSnapTarget("mem", "snaps"), WithSnapMinDeltas(3))
	ctx := context.Background()

	writeAndRead := func() {
		t.Helper()
		writeDelta(t, c, store, "doc", "/n", MergeTypeReplace, `1`)
		if _, err := ReadString(ctx, c.List(ctx, "doc")); err != nil {
			t.Fatal(err)
		}
	}

	writeAndRead()
	writeAndRead()
	if waitFor(func() bool { return snapPuts.Load() > 0 }) {
		t.Fatalf("snapshot uploaded below the threshold (%d puts)", snapPuts.Load())
	}
	writeAndRead()
	if !waitFor(func() bool { s, _ := liveSnap(ctx, c, "doc"); return s != nil }) {
		t.Fatal("third delta must trigger a snapshot")
	}
	if snapPuts.Load() != 1 {
		t.Fatalf("snapshot uploads = %d, want 1", snapPuts.Load())
	}
}

// TestSnapshotOnFileBackend：delta 放在对象存储里，快照放在一棵目录树里——
// 这是文件系统快照目标必然带来的拆分，因为它无法为上传做预签名。记录下来
// 的 URI 只指明 bucket 和路径，所以目录树挂载在别处的第二个进程读到的是
// 同一个快照。
func TestSnapshotOnFileBackend(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, root, ctx := mem.New(), t.TempDir(), context.Background()
	resolver := func(root string) storage.Resolver {
		deltas := presignResolver(store)
		return func(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
			if provider == "file" {
				return file.New(root).Bucket(bucket), nil
			}
			return deltas(kind, provider, bucket)
		}
	}
	c := testClient(prefix, rdb, resolver(root), WithSnapTarget("file", "snaps"))

	// 以点开头的路径段在磁盘上是一个普通文件夹。
	const catalog, doc = "acme/.common/orders", `{"total":7}`
	h := writeDelta(t, c, store, catalog, "/total", MergeTypeReplace, `7`)
	if got, err := ReadString(ctx, c.List(ctx, catalog)); err != nil || got != doc {
		t.Fatalf("first read = %q, %v", got, err)
	}

	var snap *SnapInfo
	if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, catalog); return snap != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
	}
	stop := c.List(ctx, catalog).LatestSnap.StopTsSeq.String()
	if want := "file://snaps/" + catalog + "/" + stop + ".snap"; snap.URI != want {
		t.Fatalf("snap URI = %q, want %q", snap.URI, want)
	}
	onDisk := filepath.Join(root, "snaps", "acme", ".common", "orders", stop+".snap")
	if data, err := os.ReadFile(onDisk); err != nil || string(data) != doc {
		t.Fatalf("snapshot file = %q, %v", data, err)
	}

	// 另一个进程：同一棵目录树，挂载在另一个位置。快照已吸收的那个 delta 被
	// 清空了，所以文档只可能来自那个文件。
	elsewhere := filepath.Join(t.TempDir(), "mnt")
	if err := os.Rename(root, elsewhere); err != nil {
		t.Fatal(err)
	}
	if err := upload(store, h, ""); err != nil {
		t.Fatal(err)
	}
	other := testClient(prefix, rdb, resolver(elsewhere), WithSnapTarget("file", "snaps"))
	list := other.List(ctx, catalog)
	if list.Err != nil || len(list.Entries) != 0 {
		t.Fatalf("list after the snapshot = %d deltas, %v; want none", len(list.Entries), list.Err)
	}
	if got, err := ReadString(ctx, list); err != nil || got != doc {
		t.Fatalf("read from the snapshot = %q, %v", got, err)
	}
}

// countedSnaps 是一个快照 bucket，用来看一次保存有没有发生：它数 Put 的
// 次数；fail 置位时 Put 失败；release 不为 nil 时，Put 等它关闭之后才继续。
type countedSnaps struct {
	storage.Storage
	puts    atomic.Int32
	fail    atomic.Bool
	entered chan struct{} // 不为 nil 时，在第一次 Put 开始时关闭
	release chan struct{}
}

func (s *countedSnaps) Put(ctx context.Context, path string, data []byte) error {
	if s.puts.Add(1) == 1 && s.entered != nil {
		close(s.entered)
	}
	if s.release != nil {
		<-s.release
	}
	if s.fail.Load() {
		return errors.New("the snapshot store is down")
	}
	return s.Storage.Put(ctx, path, data)
}

// snapLockClients 返回接在同一个 Redis 前缀和同一个存储上的 n 个 Client，
// 也就是同一个 Lake 的 n 个进程：它们之间没有任何进程内的共享状态。快照都
// 保存到 snaps。
func snapLockClients(t *testing.T, n int) (clients []*Client, store *mem.Store, snaps *countedSnaps) {
	t.Helper()
	rdb, prefix := redisTestDB(t, 13), testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store = mem.New()
	snaps = &countedSnaps{Storage: store.Bucket("snaps")}
	for range n {
		clients = append(clients, testClient(prefix, rdb, func(kind storage.Kind, _, bucket string) (storage.Storage, error) {
			if kind == storage.Snap {
				return snaps, nil
			}
			return presignBucket{store.Bucket(bucket)}, nil
		}, WithSnapTarget("mem", "snaps")))
	}
	return clients, store, snaps
}

// saveIsOver 等到 c 为 catalog 交出去的那次快照保存结束，不管它存没存。
func saveIsOver(c *Client, catalog string) bool {
	return waitFor(func() bool { _, busy := c.snapSaving.Load(catalog); return !busy })
}

// TestSnapshotLock_OneProcessSavesASnapshot：多个进程同时读到同一次新写入，
// 每个都合并出同一份文档，也都想把它保存为快照。保存之前先在索引 Redis 里
// 取一把锁，取不到的就不保存：这份快照只上传一次。保存结束，锁就释放。
func TestSnapshotLock_OneProcessSavesASnapshot(t *testing.T) {
	clients, store, snaps := snapLockClients(t, 3)
	snaps.entered, snaps.release = make(chan struct{}), make(chan struct{})
	ctx, first := context.Background(), clients[0]
	writeDelta(t, first, store, "doc", "/", MergeTypeReplace, `{"a":1}`)

	if _, err := ReadString(ctx, first.List(ctx, "doc")); err != nil {
		t.Fatal(err)
	}
	<-snaps.entered // 第一个进程的保存正在上传
	for _, c := range clients[1:] {
		if got, err := ReadString(ctx, c.List(ctx, "doc")); err != nil || got != `{"a":1}` {
			t.Fatalf("a read beside the save = %q, %v", got, err)
		}
		if !saveIsOver(c, "doc") {
			t.Fatal("the save of a process that did not get the lock did not end")
		}
	}
	if n := snaps.puts.Load(); n != 1 {
		t.Fatalf("%d uploads of the snapshot, want 1: only the process with the lock saves", n)
	}

	close(snaps.release)
	if !waitFor(func() bool { snap, _ := liveSnap(ctx, first, "doc"); return snap != nil }) {
		t.Fatal("no snapshot was saved")
	}
	if n, err := redisOf(first).Exists(ctx, keyOf(first, ":l:doc")).Result(); err != nil || n != 0 {
		t.Fatalf("the lock after the save: exists=%d, %v; want it released", n, err)
	}
}

// TestSnapshotLock_AFailedSaveKeepsTheLock：保存失败时锁不释放，留到它自己
// 过期。在那之前，这个 catalog 不再被尝试保存，不管是哪个进程：快照存储出
// 故障时，不是每次读取都把整份文档再上传一遍。锁过期之后，下一次读取照常
// 保存。
func TestSnapshotLock_AFailedSaveKeepsTheLock(t *testing.T) {
	clients, store, snaps := snapLockClients(t, 2)
	ctx, a, b := context.Background(), clients[0], clients[1]
	writeDelta(t, a, store, "doc", "/", MergeTypeReplace, `{"a":1}`)
	lock := keyOf(a, ":l:doc")

	snaps.fail.Store(true)
	if _, err := ReadString(ctx, a.List(ctx, "doc")); err != nil {
		t.Fatal(err)
	}
	if !saveIsOver(a, "doc") || snaps.puts.Load() != 1 {
		t.Fatalf("the failing save: %d uploads tried, want 1", snaps.puts.Load())
	}
	if ttl, err := redisOf(a).TTL(ctx, lock).Result(); err != nil || ttl <= 0 || ttl > time.Minute {
		t.Fatalf("the lock after a failed save: ttl=%v, %v; want it kept, for a minute at most", ttl, err)
	}

	snaps.fail.Store(false) // 存储恢复了，但锁还在
	for _, c := range []*Client{a, b} {
		if _, err := ReadString(ctx, c.List(ctx, "doc")); err != nil {
			t.Fatal(err)
		}
		if !saveIsOver(c, "doc") {
			t.Fatal("the save did not end")
		}
	}
	if n := snaps.puts.Load(); n != 1 {
		t.Fatalf("%d uploads, want 1: no save is tried while the lock is there", n)
	}

	if err := redisOf(a).Del(ctx, lock).Err(); err != nil { // 一分钟过去了
		t.Fatal(err)
	}
	if _, err := ReadString(ctx, b.List(ctx, "doc")); err != nil {
		t.Fatal(err)
	}
	if !waitFor(func() bool { snap, _ := liveSnap(ctx, b, "doc"); return snap != nil }) {
		t.Fatal("no snapshot was saved once the lock was gone")
	}
	if n, err := redisOf(a).Exists(ctx, lock).Result(); err != nil || n != 0 || snaps.puts.Load() != 2 {
		t.Fatalf("after the save: lock exists=%d, %v, %d uploads; want it released after 2", n, err, snaps.puts.Load())
	}
}
