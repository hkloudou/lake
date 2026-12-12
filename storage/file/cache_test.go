package file

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// age 让一个缓存文件看起来像是在 d 之前写入的。
func age(t *testing.T, name string, d time.Duration) {
	t.Helper()
	old := time.Now().Add(-d)
	if err := os.Chtimes(name, old, old); err != nil {
		t.Fatal(err)
	}
}

// files 列出一个缓存目录里的名字，已排序。
func files(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// TestCache_ReadThroughThenHit：一次未命中运行 loader 一次，并把字节存到
// root/namespace/key；此后不再需要 loader。
func TestCache_ReadThroughThenHit(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	loads := 0
	load := func() ([]byte, error) { loads++; return []byte(`{"a":1}`), nil }

	if got, err := c.Take(ctx, "oss/snaps", "users/1_1.snap", load); err != nil || string(got) != `{"a":1}` {
		t.Fatalf("first Take = %q, %v", got, err)
	}
	// 先是内容原样，然后是四个字节：对条目名、一个零字节和内容计算的 CRC-32C
	// （0x24144a81，是脱离这段代码另行算出的）。
	onDisk := filepath.Join(root, "oss", "snaps", "users", "1_1.snap")
	want := append([]byte(`{"a":1}`), 0x24, 0x14, 0x4a, 0x81)
	if data, err := os.ReadFile(onDisk); err != nil || !bytes.Equal(data, want) {
		t.Fatalf("cache file = %q, %v; want %q", data, err, want)
	}
	got, err := c.Take(ctx, "oss/snaps", "users/1_1.snap", func() ([]byte, error) {
		return nil, errors.New("a hit must not run the loader")
	})
	if err != nil || string(got) != `{"a":1}` || loads != 1 {
		t.Fatalf("second Take = %q, %v after %d loads; want the stored bytes and one load", got, err, loads)
	}
}

// TestCache_AnOldEntryIsStillServed：快照不会因年龄而过时。很久以前
// 缓存的快照，在保存更新的快照之前一直是该 catalog 的当前快照，所以不问
// bucket 就提供它。
func TestCache_AnOldEntryIsStillServed(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("current")); err != nil {
		t.Fatal(err)
	}
	age(t, filepath.Join(root, "ns", "users", "1_1.snap"), 1000*time.Hour)
	got, err := c.Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return nil, errors.New("unexpected load") })
	if err != nil || string(got) != "current" {
		t.Fatalf("Take = %q, %v; want the cached snapshot", got, err)
	}
}

// TestCache_KeepsAWindowBeforeTheNewestSnapshot：一个目录保留截止点落在其最新
// 快照的截止点往前一个窗口之内的快照，一个不落，并丢掉更早的那些。截止点
// 从文件名读出，而不是取文件写入的时间。凡不是该目录快照的东西都留在原处。
func TestCache_KeepsAWindowBeforeTheNewestSnapshot(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 2*time.Second)
	dir := filepath.Join(root, "ns", "users")
	set := func(key string) {
		t.Helper()
		if err := c.Set(ctx, "ns", key, []byte("x")); err != nil {
			t.Fatalf("Set %s: %v", key, err)
		}
	}

	// 同一秒内的三个快照，加上下一秒的一个：全都在最新快照之前的两秒之内。
	for _, key := range []string{"users/1700000000_12.snap", "users/1700000000_5.snap", "users/1700000001_1.snap", "users/1700000000_7.snap"} {
		set(key)
	}
	want := []string{"1700000000_12.snap", "1700000000_5.snap", "1700000000_7.snap", "1700000001_1.snap"}
	if got := files(t, dir); !slices.Equal(got, want) {
		t.Fatalf("snapshots within the window: %v, want all of %v", got, want)
	}

	// 最新快照往后移了两秒：第 1700000000 秒现在早于窗口，于是它的三个文件
	// 全部被删掉。
	set("users/1700000003_1.snap")
	if got, want := files(t, dir), []string{"1700000001_1.snap", "1700000003_1.snap"}; !slices.Equal(got, want) {
		t.Fatalf("after the newest moved on: %v, want %v", got, want)
	}

	// 不是这个目录的快照：一个 delta，以及一个下级 catalog。
	set("users/0123456789abcdef0123456789abcdef.dat")
	set("users/orders/1_1.snap")
	// 早于窗口的快照不被收进来。
	set("users/1700000000_9.snap")
	want = []string{"0123456789abcdef0123456789abcdef.dat", "1700000001_1.snap", "1700000003_1.snap", "orders"}
	if got := files(t, dir); !slices.Equal(got, want) {
		t.Fatalf("after a delta, a catalog below and a too-old snapshot: %v, want %v", got, want)
	}
	if got := files(t, filepath.Join(dir, "orders")); !slices.Equal(got, []string{"1_1.snap"}) {
		t.Fatalf("the catalog below was touched: %v", got)
	}
}

// TestCache_ASnapshotFromBeforeTheWindowIsNotStored：仍然拿着很久以前的指针的
// 读取方从 bucket 取得它的快照，缓存不把它收进来。窗口之内的快照则和其他任何
// 快照一样存入，不管它是否比最新的旧。
func TestCache_ASnapshotFromBeforeTheWindowIsNotStored(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Second)
	if err := c.Set(ctx, "ns", "users/5_2.snap", []byte("newest")); err != nil {
		t.Fatal(err)
	}
	loads := 0
	for range 2 {
		got, err := c.Take(ctx, "ns", "users/3_1.snap", func() ([]byte, error) { loads++; return []byte("older"), nil })
		if err != nil || string(got) != "older" {
			t.Fatalf("Take from before the window = %q, %v", got, err)
		}
	}
	if loads != 2 {
		t.Errorf("the snapshot from before the window was loaded %d times, want 2: it is not kept", loads)
	}
	for _, key := range []string{"users/5_1.snap", "users/4_7.snap"} {
		if err := c.Set(ctx, "ns", key, []byte("inside the window")); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := files(t, filepath.Join(root, "ns", "users")), []string{"4_7.snap", "5_1.snap", "5_2.snap"}; !slices.Equal(got, want) {
		t.Fatalf("directory = %v, want %v", got, want)
	}
}

// TestCache_AWindowBelowASecondMeansTheDefault：零，以及在该传时长的地方
// 传入的一个裸数字，都表示五分钟。
func TestCache_AWindowBelowASecondMeansTheDefault(t *testing.T) {
	for _, window := range []time.Duration{0, 2, -time.Minute} {
		root, ctx := t.TempDir(), context.Background()
		c := NewCache(root, window)
		for _, key := range []string{"users/1700000000_1.snap", "users/1700000001_1.snap", "users/1700000300_1.snap", "users/1700000301_1.snap"} {
			if err := c.Set(ctx, "ns", key, []byte("x")); err != nil {
				t.Fatal(err)
			}
		}
		want := []string{"1700000001_1.snap", "1700000300_1.snap", "1700000301_1.snap"}
		if got := files(t, filepath.Join(root, "ns", "users")); !slices.Equal(got, want) {
			t.Errorf("window %v: directory = %v, want the five minutes before the newest %v", window, got, want)
		}
	}
}

// TestCache_AFileStillBeingReadIsNotSwept：Sweep 依据文件的修改时间，
// 而命中一个超过一小时没被动过的文件会把这个时间设为现在。所以两个
// 在同样久之前缓存的快照，仍在被读取的那个留下，另一个被删掉。命中一个
// 新近的文件不写入任何东西。
func TestCache_AFileStillBeingReadIsNotSwept(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	for _, key := range []string{"read/1_1.snap", "idle/1_1.snap", "recent/1_1.snap"} {
		if err := c.Set(ctx, "ns", key, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	path := func(key string) string { return filepath.Join(root, "ns", filepath.FromSlash(key)) }
	age(t, path("read/1_1.snap"), 3*time.Hour)
	age(t, path("idle/1_1.snap"), 3*time.Hour)
	age(t, path("recent/1_1.snap"), 10*time.Minute)
	before, err := os.Stat(path("recent/1_1.snap"))
	if err != nil {
		t.Fatal(err)
	}

	hit := func(key string) {
		t.Helper()
		if got, err := c.Take(ctx, "ns", key, func() ([]byte, error) { return nil, errors.New("unexpected load") }); err != nil || string(got) != "x" {
			t.Fatalf("Take %s = %q, %v; want a hit", key, got, err)
		}
	}
	hit("read/1_1.snap")
	hit("recent/1_1.snap")
	if after, _ := os.Stat(path("recent/1_1.snap")); !after.ModTime().Equal(before.ModTime()) {
		t.Errorf("a hit on a file written ten minutes ago changed its time: %v -> %v", before.ModTime(), after.ModTime())
	}

	removed, _, err := c.Sweep(ctx, 2*time.Hour)
	if err != nil || removed != 1 {
		t.Fatalf("Sweep = %d removed, %v; want only the file nobody read", removed, err)
	}
	if _, err := os.Stat(path("read/1_1.snap")); err != nil {
		t.Errorf("the file that was just read was swept: %v", err)
	}
	if _, err := os.Stat(path("idle/1_1.snap")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the file nobody read survived the sweep: %v", err)
	}
}

// TestCache_TrimsEvenWhenTheWriteFails：修剪在写入之前，所以一个存不进
// 新条目的目录（磁盘写满）仍然会失去早于窗口的快照，而这正是重新腾出
// 空间的办法。
func TestCache_TrimsEvenWhenTheWriteFails(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Second)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("x")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "ns", "users")
	// 新条目的文件该放的位置上有一个目录：写入失败。
	if err := os.Mkdir(filepath.Join(dir, "5_1.snap"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, "ns", "users/5_1.snap", []byte("x")); err == nil {
		t.Fatal("the write was expected to fail")
	}
	if _, err := os.Stat(filepath.Join(dir, "1_1.snap")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the snapshot from before the window survived a failed write: %v", err)
	}
}

// TestCache_Sweep：一次清扫够得到每个目录，包括再也没有东西写入的那些。
// 它删除写入至今已超过给定年龄的东西，保留其余的，并报告它删除了什么、
// 还剩多少字节。
func TestCache_Sweep(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	for key, body := range map[string]string{
		"idle/1_1.snap":         "gone-1",
		"idle/nested/1_1.snap":  "gone-2",
		"busy/1_1.snap":         "gone-3",
		"busy/2_1.snap":         "kept-12345",
		"other/deep/a/1_1.snap": "kept-1",
	} {
		if err := c.Set(ctx, "oss/snaps", key, []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	base := filepath.Join(root, "oss", "snaps")
	for _, old := range []string{"idle/1_1.snap", "idle/nested/1_1.snap", "busy/1_1.snap"} {
		age(t, filepath.Join(base, filepath.FromSlash(old)), 2*time.Hour)
	}

	var kept int64
	for _, key := range []string{"busy/2_1.snap", "other/deep/a/1_1.snap"} {
		info, err := os.Stat(filepath.Join(base, filepath.FromSlash(key)))
		if err != nil {
			t.Fatal(err)
		}
		kept += info.Size()
	}
	removed, remaining, err := c.Sweep(ctx, time.Hour)
	if err != nil || removed != 3 || remaining != kept {
		t.Fatalf("Sweep = %d removed, %d bytes remaining, %v; want 3 removed and the %d bytes of the two kept files", removed, remaining, err, kept)
	}
	for key, want := range map[string]bool{
		"idle/1_1.snap": false, "idle/nested/1_1.snap": false, "busy/1_1.snap": false,
		"busy/2_1.snap": true, "other/deep/a/1_1.snap": true,
	} {
		_, err := os.Stat(filepath.Join(base, filepath.FromSlash(key)))
		if (err == nil) != want {
			t.Errorf("%s exists = %v, want %v", key, err == nil, want)
		}
	}
}

// TestCache_SweepEdges：不给年龄时，一次清扫只做测量；从未被写入过的缓存
// 是空的，不是错误；被取消的 context 会让它停下。
func TestCache_SweepEdges(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()

	c := NewCache(root, time.Hour)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("12345")); err != nil {
		t.Fatal(err)
	}
	onDisk := filepath.Join(root, "ns", "users", "1_1.snap")
	age(t, onDisk, 1000*time.Hour)
	info, err := os.Stat(onDisk)
	if err != nil {
		t.Fatal(err)
	}
	if removed, remaining, err := c.Sweep(ctx, 0); err != nil || removed != 0 || remaining != info.Size() {
		t.Fatalf("Sweep without an age = %d removed, %d bytes, %v; want 0 removed, %d bytes", removed, remaining, err, info.Size())
	}

	never := NewCache(filepath.Join(root, "never-created"), time.Hour)
	if removed, remaining, err := never.Sweep(ctx, time.Hour); err != nil || removed != 0 || remaining != 0 {
		t.Fatalf("Sweep of a missing root = %d, %d, %v; want an empty result", removed, remaining, err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := c.Sweep(cancelled, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sweep with a cancelled context = %v, want context.Canceled", err)
	}
}

// TestCache_SweepCountsWhatItCouldNotRemove：一个足够旧却删不掉的文件（这里
// 是因为它的目录只读）仍然占着它的空间，所以它算在剩下的字节里，而不算
// 在已删除的里面。
func TestCache_SweepCountsWhatItCouldNotRemove(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("12345")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "ns", "users")
	onDisk := filepath.Join(dir, "1_1.snap")
	age(t, onDisk, 1000*time.Hour)
	info, err := os.Stat(onDisk)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	if err := os.Remove(onDisk); err == nil {
		t.Skip("this user can remove a file from a read-only directory")
	}

	removed, remaining, err := c.Sweep(ctx, time.Hour)
	if err != nil || removed != 0 || remaining != info.Size() {
		t.Fatalf("Sweep = %d removed, %d bytes, %v; want 0 removed and the %d bytes still there", removed, remaining, err, info.Size())
	}
	if _, err := os.Stat(onDisk); err != nil {
		t.Fatalf("the file is gone: %v", err)
	}
}

// TestCache_LoaderErrorIsNotStored：加载失败时返回这个失败，并且
// 不留下任何条目。
func TestCache_LoaderErrorIsNotStored(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	sentinel := errors.New("bucket unavailable")
	if _, err := NewCache(root, time.Hour).Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return nil, sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want the loader's error", err)
	}
	if _, err := os.Stat(filepath.Join(root, "ns", "users", "1_1.snap")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a failed load left an entry in the cache: %v", err)
	}
}

// TestCache_ConcurrentMissSharesTheLoad：在同一个条目正在加载时未命中它的
// 调用方，等待那次加载，而不是各自发起一次。
func TestCache_ConcurrentMissSharesTheLoad(t *testing.T) {
	ctx := context.Background()
	c := NewCache(t.TempDir(), time.Hour)
	var loads atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	load := func() ([]byte, error) {
		loads.Add(1)
		once.Do(func() { close(entered) })
		<-release
		return []byte("v"), nil
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if got, err := c.Take(ctx, "ns", "users/1_1.snap", load); err != nil || string(got) != "v" {
				t.Errorf("Take = %q, %v", got, err)
			}
		})
	}
	<-entered
	time.Sleep(20 * time.Millisecond) // 让其他调用方走到等待处
	close(release)
	wg.Wait()
	// 在加载完成之后才被调度到的调用方会找到文件。未命中之后、又在 flight
	// 结束之后才开始的调用方会再加载一次；八次加载则说明什么都没有共享。
	if n := loads.Load(); n > 2 {
		t.Fatalf("loader ran %d times for one entry", n)
	}
}

// TestCache_RefusesPathsOutsideTheRoot：条目名的两个部分都不得离开缓存目录。
func TestCache_RefusesPathsOutsideTheRoot(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	for _, tc := range []struct{ namespace, key string }{
		{"ns", "../outside"},
		{"..", "outside"},
		{"ns", ""},
		{"", "k"},
		{"ns", filepath.Join(filepath.Dir(root), "outside")},
	} {
		if err := c.Set(ctx, tc.namespace, tc.key, []byte("x")); err == nil {
			t.Errorf("Set(%q, %q) was accepted", tc.namespace, tc.key)
		}
		if _, err := c.Take(ctx, tc.namespace, tc.key, func() ([]byte, error) { return []byte("x"), nil }); err == nil {
			t.Errorf("Take(%q, %q) was accepted", tc.namespace, tc.key)
		}
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(root), "outside")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a file was written outside the root: %v", err)
	}
}

// TestCache_DeletesBesideReadersAreOnlyMisses：文件在读取方眼皮底下消失：
// 更新的快照不断到来，把较旧的挤出去，一个循环运行的清扫找到什么就删什么；
// 然而每次 Take 都返回完整、正确的字节，没有错误。被删除的文件是一次未命中，
// 绝不是冲突。
func TestCache_DeletesBesideReadersAreOnlyMisses(t *testing.T) {
	ctx := context.Background()
	c := NewCache(t.TempDir(), time.Second)
	keys := []string{"a/1_1.snap", "a/2_1.snap", "a/3_1.snap", "a/4_1.snap", "b/1_1.snap", "b/c/1_1.snap"}
	body := func(key string) []byte { return bytes.Repeat([]byte(key+"|"), 4096) } // 每个约 50 KB

	var (
		wg      sync.WaitGroup
		stop    = make(chan struct{})
		removed atomic.Int64
		takes   atomic.Int64
	)
	running := func() bool {
		select {
		case <-stop:
			return false
		default:
			return true
		}
	}
	wg.Go(func() {
		for running() {
			n, _, err := c.Sweep(ctx, time.Millisecond)
			if err != nil {
				t.Errorf("Sweep: %v", err)
				return
			}
			removed.Add(int64(n))
		}
	})
	for range 8 {
		wg.Go(func() {
			for i := 0; running(); i++ {
				key := keys[i%len(keys)]
				got, err := c.Take(ctx, "ns", key, func() ([]byte, error) { return body(key), nil })
				if err != nil || !bytes.Equal(got, body(key)) {
					t.Errorf("Take(%s) = %d bytes, %v; want the whole entry and no error", key, len(got), err)
					return
				}
				takes.Add(1)
			}
		})
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
	if removed.Load() == 0 || takes.Load() == 0 {
		t.Fatalf("%d reads, %d files deleted by the sweep: the test did not exercise deletes beside readers", takes.Load(), removed.Load())
	}
	t.Logf("%d reads beside %d sweep deletions", takes.Load(), removed.Load())
}

// TestCache_AFileThatDoesNotCheckOutIsAMiss：缓存绝不能用错误的字节来回答。
// 被截短、被损坏、被清空或以另一种格式写入的文件，都当作缺失的文件处理：
// 由 loader 来回答，之后文件又是完整的了。
func TestCache_AFileThatDoesNotCheckOutIsAMiss(t *testing.T) {
	const body = `{"name":"Alice","orders":[1,2,3]}`
	for name, damage := range map[string]func([]byte) []byte{
		"cut short":         func(b []byte) []byte { return b[:len(b)-3] },
		"cut at a boundary": func(b []byte) []byte { return b[:len(b)-4] }, // 不带校验和的内容
		"one byte changed":  func(b []byte) []byte { b[len(b)-9] ^= 0x01; return b },
		"empty":             func([]byte) []byte { return nil },
		"checksum only":     func(b []byte) []byte { return b[len(b)-4:] },
		"a byte appended":   func(b []byte) []byte { return append(b, '}') },
		"zeros appended":    func(b []byte) []byte { return append(b, 0, 0, 0, 0) },
		"checksum replaced": func(b []byte) []byte { copy(b[len(b)-4:], []byte{0, 0, 0, 0}); return b },
		// 大小已记录而数据还没记录时，崩溃可能留下的样子：长度正确，但本该是
		// 结尾的地方是零。
		"end zero-filled": func(b []byte) []byte { clear(b[len(b)-12:]); return b },
		"another layout":  func(b []byte) []byte { return append([]byte{0, 0, 0, 33, 1, 2, 3, 4}, b[:len(b)-4]...) },
	} {
		t.Run(name, func(t *testing.T) {
			root, ctx := t.TempDir(), context.Background()
			c := NewCache(root, time.Hour)
			if err := c.Set(ctx, "ns", "users/1_1.snap", []byte(body)); err != nil {
				t.Fatal(err)
			}
			onDisk := filepath.Join(root, "ns", "users", "1_1.snap")
			whole, err := os.ReadFile(onDisk)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(onDisk, damage(bytes.Clone(whole)), 0o644); err != nil {
				t.Fatal(err)
			}

			loads := 0
			got, err := c.Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { loads++; return []byte(body), nil })
			if err != nil || string(got) != body || loads != 1 {
				t.Fatalf("Take of the damaged file = %q, %v after %d loads; want the loader's bytes", got, err, loads)
			}
			got, err = c.Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return nil, errors.New("unexpected load") })
			if err != nil || string(got) != body {
				t.Fatalf("Take after the reload = %q, %v; want a hit on the rewritten file", got, err)
			}
		})
	}
}

// TestCache_NamesThatDifferOnlyInCaseNeverShareContent：catalog 名区分
// 大小写。在不区分大小写的文件系统上，"Users" 和 "users" 是同一个目录，它们的
// 快照是同一个文件；即便如此，两个 catalog 谁也不会拿到对方的快照，因为文件
// 写明了它所存的条目。在区分大小写的文件系统上，两者只是各有各的文件；这个
// 测试在两种文件系统上都成立。
func TestCache_NamesThatDifferOnlyInCaseNeverShareContent(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	load := func(body string) func() ([]byte, error) {
		return func() ([]byte, error) { return []byte(body), nil }
	}
	if err := c.Set(ctx, "ns", "Users/1_1.snap", []byte("upper")); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if got, err := c.Take(ctx, "ns", "users/1_1.snap", load("lower")); err != nil || string(got) != "lower" {
			t.Fatalf(`Take of "users" = %q, %v; want its own snapshot`, got, err)
		}
		if got, err := c.Take(ctx, "ns", "Users/1_1.snap", load("upper")); err != nil || string(got) != "upper" {
			t.Fatalf(`Take of "Users" = %q, %v; want its own snapshot`, got, err)
		}
	}
}
