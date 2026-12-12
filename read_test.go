package lake

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/cached"
	"github.com/hkloudou/lake/v3/storage/file"
	"github.com/hkloudou/lake/v3/storage/mem"
)

func TestFillBodies_CanceledContextDoesNotHang(t *testing.T) {
	c := newDeadClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan []error, 1)
	go func() {
		var failed []error
		c.fillBodies(ctx, []index.DeltaInfo{{
			TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 1},
			URI:   "mem://data/missing.dat",
		}}, func(err error) { failed = append(failed, err) })
		done <- failed
	}()

	select {
	case failed := <-done:
		if len(failed) != 0 {
			t.Fatalf("fetches failed: %v; want none started under a context that has ended", failed)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("fillBodies hung after context cancellation")
	}
}

// TestReadBytesMutationDoesNotCorruptSnapshot 固定 ReadBytes 交给调用方的
// 字节与异步快照保存所持久化的字节之间的隔离：调用方拥有自己的切片，可以
// 立即修改它，而快照仍必须保存原始的合并文档。（这里曾经共用一个切片，
// 调用方的修改因此可能让一份损坏的快照被持久化，进而污染此后对该 catalog
// 的每次读取。）
func TestReadBytesMutationDoesNotCorruptSnapshot(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	const doc = `{"name":"Alice"}`
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, doc)

	list := c.List(ctx, "users")
	if list.Err != nil {
		t.Fatalf("List: %v", list.Err)
	}
	got, err := ReadBytes(ctx, list)
	if err != nil {
		t.Fatalf("ReadBytes: %v", err)
	}
	// 调用方立刻修改自己拿到的结果，此时快照保存可能还在后台运行。
	for i := range got {
		got[i] = 'X'
	}

	var snap *SnapInfo
	if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, "users"); return snap != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
	}
	_, _, path, err := objkey.ParseURI(snap.URI)
	if err != nil {
		t.Fatalf("parse snap URI %q: %v", snap.URI, err)
	}
	data, err := store.Bucket("snaps").Get(ctx, path)
	if err != nil {
		t.Fatalf("fetch snap object: %v", err)
	}
	if string(data) != doc {
		t.Fatalf("snapshot content corrupted by caller mutation: got %q, want %q", data, doc)
	}
}

// TestPoisonBodyFailsLoudly 固定 Lake 从不检查的 body 的约定：客户端向它的
// 预签名位置上传了垃圾数据，Notify 记录了这个 delta，读取必须失败，并指明
// 出问题的 delta——而不是悄悄把垃圾数据拼进合并文档，再把这份损坏持久化为
// 该 catalog 的快照（那会污染此后的每次读取）。
func TestPoisonBodyFailsLoudly(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	// 这次“上传”：无效的 JSON，正是有 bug 的或恶意的客户端能放到预签名 URL 上
	// 的东西。
	h := writeDelta(t, c, store, "users", "/profile", MergeTypeReplace, `{invalid`)

	list := c.List(ctx, "users")
	if list.Err != nil {
		t.Fatalf("List: %v", list.Err)
	}
	_, err := ReadString(ctx, list)
	if err == nil {
		t.Fatal("read of a poison body must fail, not return a corrupt document")
	}
	// 错误必须带上运维人员定位这个 delta 所需的信息。
	for _, want := range []string{list.Entries[0].TsSeq.String(), h.URI} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should identify the offending delta (%s): %v", want, err)
		}
	}

	// 失败的读取不得生成任何快照。
	if snap, _ := liveSnap(ctx, c, "users"); snap != nil {
		t.Fatalf("a failed read must not persist a snapshot, got %+v", snap)
	}

	// 恢复：用合并错误指明的 tsSeq 调用 RemoveDelta，清掉这个坏条目，catalog
	// 就又能读取了。
	removed, err := c.RemoveDelta(ctx, "users", list.Entries[0].TsSeq.String())
	if err != nil {
		t.Fatalf("RemoveDelta: %v", err)
	}
	if !removed {
		t.Fatal("RemoveDelta reported nothing removed")
	}
	got, err := ReadString(ctx, c.List(ctx, "users"))
	if err != nil {
		t.Fatalf("read after RemoveDelta: %v", err)
	}
	if got != "{}" {
		t.Fatalf("read after RemoveDelta = %q, want empty document", got)
	}
}

type panickingStore struct{ storage.Storage }

func (panickingStore) GetWithMeta(context.Context, string) ([]byte, map[string]string, error) {
	panic("backend boom")
}

// TestReadStoragePanicIsReturned：body 是在读取自己启动的 goroutine 上获取
// 的，调用方的 recover 够不到那里。存储后端里的 panic 必须作为这次读取的
// 错误返回，而不是终止进程。
func TestReadStoragePanicIsReturned(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	c.resolve = func(storage.Kind, string, string) (storage.Storage, error) { return panickingStore{}, nil }

	_, err := ReadString(ctx, c.List(ctx, "users"))
	if err == nil || !strings.Contains(err.Error(), "storage panicked") || !strings.Contains(err.Error(), "backend boom") {
		t.Fatalf("read = %v, want the backend's panic as an error", err)
	}
}

// TestAnObjectWithoutItsMetadataFailsLoudly：一次写入写到哪里、如何合并，
// 只记在它的对象的元数据里，别处都没有。不带这份元数据的对象——不是通过
// 预签名 URL 而是用别的办法放进去的，或者是被某个丢掉了元数据的工具复制
// 过来的——必须让读取失败，并指明是哪个 delta。它绝不会被合并到一个猜出来
// 的位置：否则，一个有合并类型而没有路径的 body 会替换掉整个文档。
func TestAnObjectWithoutItsMetadataFailsLoudly(t *testing.T) {
	for name, meta := range map[string]map[string]string{
		"no metadata":        nil,
		"no path":            {metaMergeType: "1"},
		"no merge type":      {metaPath: "/profile"},
		"unknown merge type": {metaPath: "/profile", metaMergeType: "3"},
		"a path that is not": {metaPath: "profile", metaMergeType: "1"},
	} {
		t.Run(name, func(t *testing.T) {
			c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
			writeDelta(t, c, store, "users", "/keep", MergeTypeReplace, `1`)
			h, err := beginWrite(c, WriteRequest{Catalog: "users", Path: "/profile", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"})
			if err != nil {
				t.Fatal(err)
			}
			h.Upload.Headers = meta // 这次上传没有发送被签名的那些内容
			if err := upload(store, h, `{"wiped":true}`); err != nil {
				t.Fatal(err)
			}
			if err := c.WriteNotify(ctx, h); err != nil {
				t.Fatal(err)
			}

			list := c.List(ctx, "users")
			bad := list.Entries[len(list.Entries)-1].TsSeq.String()
			_, err = ReadString(ctx, list)
			if err == nil || !strings.Contains(err.Error(), "metadata") {
				t.Fatalf("read = %v; want it to fail on the object's metadata", err)
			}
			for _, want := range []string{bad, h.URI, "RemoveDelta"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error should name %q: %v", want, err)
				}
			}
			if snap, _ := liveSnap(ctx, c, "users"); snap != nil {
				t.Fatalf("a failed read must not persist a snapshot, got %+v", snap)
			}

			if removed, err := c.RemoveDelta(ctx, "users", bad); err != nil || !removed {
				t.Fatalf("RemoveDelta = %v, %v", removed, err)
			}
			if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != `{"keep":1}` {
				t.Fatalf("read after RemoveDelta = %q, %v; want the writes before it", got, err)
			}
		})
	}
}

// TestRead_ABodyNestedTooDeepForItsPathFailsTheRead：嵌套深度达到
// encoding/json 所能读取的上限的 body，单独看是有效的；在它上面再加一层键，
// 文档就超深了一层。这样的一次写入会像任何无法使用的 body 一样让读取失败：
// 每个 Read* 都返回这个错误，错误里指明是哪次写入，不会由它保存出快照，
// RemoveDelta 能让 catalog 恢复。假如反过来把它合并并存成了快照，此后每次
// 需要解码的读取都会失败，而且已经没有可以移除的东西了。
func TestRead_ABodyNestedTooDeepForItsPathFailsTheRead(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"ok":1}`)
	deep := writeDelta(t, c, store, "doc", "/a", MergeTypeReplace, strings.Repeat("[", 10000)+"0"+strings.Repeat("]", 10000))

	for name, read := range map[string]func(*ListResult) error{
		"ReadBytes":  func(l *ListResult) error { _, err := ReadBytes(ctx, l); return err },
		"ReadString": func(l *ListResult) error { _, err := ReadString(ctx, l); return err },
		"ReadMap":    func(l *ListResult) error { _, err := ReadMap(ctx, l); return err },
	} {
		err := read(c.List(ctx, "doc"))
		if err == nil || !strings.Contains(err.Error(), "nested too deep") || !strings.Contains(err.Error(), deep.URI) {
			t.Errorf("%s: %v; want an error that says the body is nested too deep and names %s", name, err, deep.URI)
		}
	}
	if snap, err := liveSnap(ctx, c, "doc"); err != nil || snap != nil {
		t.Fatalf("a snapshot was saved from a document that cannot be read: %+v, %v", snap, err)
	}

	list := c.List(ctx, "doc")
	if len(list.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(list.Entries))
	}
	if removed, err := c.RemoveDelta(ctx, "doc", list.Entries[1].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: %v, %v", removed, err)
	}
	if got, err := ReadString(ctx, c.List(ctx, "doc")); err != nil || got != `{"ok":1}` {
		t.Fatalf("after the removal: %s, %v", got, err)
	}
}

// TestRead_AnEmptySnapshotIsAnError：空对象不是文档，Lake 也从不保存这样的
// 对象。如果把它当作什么都没有来读，catalog 就成了它之后写入的那些内容——
// 而这又会被存为下一个快照，丢失的那个快照里保存的一切就彻底没了。所以
// 读取会失败，不论快照之后有没有写入，也不保存任何东西。
func TestRead_AnEmptySnapshotIsAnError(t *testing.T) {
	for name, emptied := range map[string]string{"no bytes at all": "", "only white space": " \n"} {
		t.Run(name, func(t *testing.T) {
			c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
			writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"history":"all of it"}`)
			if _, err := ReadString(ctx, c.List(ctx, "doc")); err != nil {
				t.Fatal(err)
			}
			if !waitFor(func() bool { snap, _ := liveSnap(ctx, c, "doc"); return snap != nil }) {
				t.Fatal("no snapshot was saved")
			}
			snap, _ := liveSnap(ctx, c, "doc")
			_, _, path, err := objkey.ParseURI(snap.URI)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Bucket("snaps").Put(ctx, path, []byte(emptied)); err != nil {
				t.Fatal(err)
			}

			if got, err := ReadString(ctx, c.List(ctx, "doc")); err == nil || !strings.Contains(err.Error(), "is empty") {
				t.Fatalf("with nothing after the snapshot: %q, %v; want an error", got, err)
			}
			writeDelta(t, c, store, "doc", "/a", MergeTypeRFC7396, `{"b":1}`)
			if got, err := ReadString(ctx, c.List(ctx, "doc")); err == nil || !strings.Contains(err.Error(), "is empty") {
				t.Fatalf("with a write after the snapshot: %q, %v; want an error", got, err)
			}
			time.Sleep(50 * time.Millisecond) // 若要保存错误文档的快照，到这时也该保存完了
			if now, _ := liveSnap(ctx, c, "doc"); now == nil || now.URI != snap.URI {
				t.Fatalf("the live snapshot changed: %+v", now)
			}
		})
	}
}

// stalling 是这样一个 bucket：on 一旦被置位，它的每次获取都一直等到自己的
// context 结束，就像一个不应答的后端。
type stalling struct {
	presignBucket
	on *atomic.Bool
}

func (s stalling) wait(ctx context.Context) error {
	if !s.on.Load() {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s stalling) Get(ctx context.Context, path string) ([]byte, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.presignBucket.Get(ctx, path)
}

func (s stalling) GetWithMeta(ctx context.Context, path string) ([]byte, map[string]string, error) {
	if err := s.wait(ctx); err != nil {
		return nil, nil, err
	}
	return s.presignBucket.GetWithMeta(ctx, path)
}

// TestRead_TheFirstFailureEndsTheRead：一次读取同时获取它的快照和它的各个
// delta，第一个失败的获取就结束这次读取。其余的获取被取消，不再等待，返回
// 的错误就是第一个失败的那个。因此，即使快照迟迟不来，无法使用的 delta 也
// 会被如实报告，并带上要移除的条目：要是它被压在快照的超时后面，就没人能
// 发现它。同样，拿不到的快照会立刻报告，而不是等每个 delta 都白白获取完
// 之后。
func TestRead_TheFirstFailureEndsTheRead(t *testing.T) {
	// 一个有快照的 catalog，以及可以让其卡住的后端。
	setup := func(t *testing.T) (c *Client, store *mem.Store, snaps, deltas *atomic.Bool) {
		rdb, prefix := redisTestDB(t, 13), testPrefix(t)
		cleanupKeys(t, rdb, prefix+":*")
		store, snaps, deltas = mem.New(), new(atomic.Bool), new(atomic.Bool)
		c = testClient(prefix, rdb, func(kind storage.Kind, _, bucket string) (storage.Storage, error) {
			if kind == storage.Snap {
				return stalling{presignBucket{store.Bucket(bucket)}, snaps}, nil
			}
			return stalling{presignBucket{store.Bucket(bucket)}, deltas}, nil
		}, WithSnapTarget("mem", "snaps"))
		ctx := context.Background()
		writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"a":1}`)
		if _, err := ReadString(ctx, c.List(ctx, "doc")); err != nil {
			t.Fatal(err)
		}
		if !waitFor(func() bool { snap, _ := liveSnap(ctx, c, "doc"); return snap != nil }) {
			t.Fatal("no snapshot was saved")
		}
		return c, store, snaps, deltas
	}
	// read 是一次两秒后就放弃的读取，连同它花了多长时间。
	read := func(c *Client) (time.Duration, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		start := time.Now()
		_, err := ReadString(ctx, c.List(ctx, "doc"))
		return time.Since(start), err
	}

	t.Run("a delta that cannot be used, and a snapshot that does not come", func(t *testing.T) {
		c, store, snaps, _ := setup(t)
		bad := writeDelta(t, c, store, "doc", "/b", MergeTypeReplace, ``)
		snaps.Store(true)
		took, err := read(c)
		if err == nil || !strings.Contains(err.Error(), "is empty") || !strings.Contains(err.Error(), bad.URI) || !strings.Contains(err.Error(), "RemoveDelta") {
			t.Errorf("the read = %v; want the error of the delta at %s, which says how to remove it", err, bad.URI)
		}
		if took > time.Second {
			t.Errorf("the read took %v: it waited for the snapshot after the delta had failed", took)
		}
	})
	t.Run("a snapshot that is gone, and deltas that do not come", func(t *testing.T) {
		c, store, _, deltas := setup(t)
		writeDelta(t, c, store, "doc", "/b", MergeTypeReplace, `2`)
		snap, _ := liveSnap(context.Background(), c, "doc")
		_, _, path, err := objkey.ParseURI(snap.URI)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Bucket("snaps").Delete(context.Background(), path); err != nil {
			t.Fatal(err)
		}
		deltas.Store(true)
		took, err := read(c)
		if err == nil || !strings.Contains(err.Error(), "load snapshot") || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the read = %v; want the error of the snapshot", err)
		}
		if took > time.Second {
			t.Errorf("the read took %v: it waited for the deltas after the snapshot had failed", took)
		}
	})
}

// heldSnaps 是一个快照 bucket：它的第一次获取一直处于进行中，直到其 context
// 结束，然后像 net/http 那样说明原因：用 context 的 cause。此后的每次获取
// 都会得到应答。
type heldSnaps struct {
	storage.Storage
	entered chan struct{} // 第一次获取处于进行中时关闭
	fetches atomic.Int32
}

func (s *heldSnaps) Get(ctx context.Context, path string) ([]byte, error) {
	if s.fetches.Add(1) > 1 {
		return s.Storage.Get(ctx, path)
	}
	close(s.entered)
	<-ctx.Done()
	return nil, context.Cause(ctx)
}

// heldDeltas 是一个 delta bucket，它的获取要等到被放行才继续。
type heldDeltas struct {
	presignBucket
	release <-chan struct{}
}

func (s heldDeltas) GetWithMeta(ctx context.Context, path string) ([]byte, map[string]string, error) {
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, nil, context.Cause(ctx)
	}
	return s.presignBucket.GetWithMeta(ctx, path)
}

// TestRead_AReadsFailureStaysItsOwn：对同一个 catalog 的两次读取，可能在
// 缓存的 single flight 里共用对其快照的一次获取。当其中一次读取因某个 delta
// 失败并取消它进行中的操作时，另一次读取——它在那个 delta 写入之前就列出了
// catalog，只需要快照——会自己去获取快照并成功。它不会收到前一次读取的
// 错误，那个错误说的是一个它从未列出过的 delta。
func TestRead_AReadsFailureStaysItsOwn(t *testing.T) {
	rdb, prefix := redisTestDB(t, 13), testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()

	// 一个有快照的 catalog，由它自己的一个 Client 写入和读取。
	w := testClient(prefix, rdb, presignResolver(store), WithSnapTarget("mem", "snaps"))
	writeDelta(t, w, store, "doc", "/", MergeTypeReplace, `{"a":1}`)
	if _, err := ReadString(ctx, w.List(ctx, "doc")); err != nil {
		t.Fatal(err)
	}
	if !waitFor(func() bool { snap, _ := liveSnap(ctx, w, "doc"); return snap != nil }) {
		t.Fatal("no snapshot was saved")
	}

	// 读取方的 Client：快照前面有一层缓存，第一次快照获取一直处于进行中，直到
	// 被取消，delta 则在被放行时才返回。
	held := &heldSnaps{Storage: store.Bucket("snaps"), entered: make(chan struct{})}
	release := make(chan struct{})
	cache := file.NewCache(t.TempDir(), 0)
	r := testClient(prefix, rdb, cached.Resolver(func(kind storage.Kind, _, bucket string) (storage.Storage, error) {
		if kind == storage.Snap {
			return held, nil
		}
		return heldDeltas{presignBucket{store.Bucket(bucket)}, release}, nil
	}, func(_, _ string) cached.Cache { return cache }))

	early := r.List(ctx, "doc") // 快照，之后什么都没有
	bad := writeDelta(t, w, store, "doc", "/b", MergeTypeReplace, ``)
	late := r.List(ctx, "doc") // 快照，外加一个无法使用的 delta

	var (
		wg                sync.WaitGroup
		got               string
		earlyErr, lateErr error
	)
	wg.Go(func() { _, lateErr = ReadString(ctx, late) })
	<-held.entered // 较晚的读取正在获取快照
	wg.Go(func() { got, earlyErr = ReadString(ctx, early) })
	time.Sleep(50 * time.Millisecond) // 让较早的读取加入那次获取；如果没加入，它就自己获取
	close(release)                    // 较晚的读取的 delta 到了，并让它失败
	wg.Wait()

	if lateErr == nil || !strings.Contains(lateErr.Error(), bad.URI) {
		t.Errorf("the late read = %v; want the error of its delta at %s", lateErr, bad.URI)
	}
	if earlyErr != nil || got != `{"a":1}` {
		t.Errorf("the early read = %q, %v; want the snapshot's document: the other read's failure is not its own", got, earlyErr)
	}
}

// racingDeltas 是为某一种交错准备的 delta bucket：位于 slow 的对象一直处于
// 进行中，直到其 context 结束，这时它通过 noticed 告知，再过片刻才返回；
// 其他每个对象都等到那个对象处于进行中之后才返回。
type racingDeltas struct {
	presignBucket
	slow             string
	entered, noticed chan struct{}
}

func (s racingDeltas) GetWithMeta(ctx context.Context, path string) ([]byte, map[string]string, error) {
	if path == s.slow {
		close(s.entered)
		<-ctx.Done()
		close(s.noticed)
		time.Sleep(50 * time.Millisecond)
		return nil, nil, ctx.Err()
	}
	select {
	case <-s.entered:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	return s.presignBucket.GetWithMeta(ctx, path)
}

// lateSnaps 是一个快照 bucket，after 一旦关闭，它就以自己的错误失败。
type lateSnaps struct {
	storage.Storage
	after <-chan struct{}
}

func (s lateSnaps) Get(ctx context.Context, _ string) ([]byte, error) {
	select {
	case <-s.after:
	case <-ctx.Done():
	}
	return nil, errors.New("late snapshot failure")
}

// TestRead_ADeltasFailureEndsTheReadAtOnce：第一个失败指的是时间上最先发生
// 的那个，不论它是哪一次获取。快照和两个 delta 都在进行中时，一个无法使用
// 的 delta 在失败的那一刻就结束这次读取——而不是等另一个 delta 收尾之后；
// 到那时，一个在它之后才失败的快照会被当成第一个失败，要移除的条目也就
// 不会被指明。
func TestRead_ADeltasFailureEndsTheReadAtOnce(t *testing.T) {
	rdb, prefix := redisTestDB(t, 13), testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()

	w := testClient(prefix, rdb, presignResolver(store), WithSnapTarget("mem", "snaps"))
	writeDelta(t, w, store, "doc", "/", MergeTypeReplace, `{"a":1}`)
	if _, err := ReadString(ctx, w.List(ctx, "doc")); err != nil {
		t.Fatal(err)
	}
	if !waitFor(func() bool { snap, _ := liveSnap(ctx, w, "doc"); return snap != nil }) {
		t.Fatal("no snapshot was saved")
	}
	bad := writeDelta(t, w, store, "doc", "/b", MergeTypeReplace, ``)
	slow := writeDelta(t, w, store, "doc", "/c", MergeTypeReplace, `3`)
	_, _, slowPath, err := objkey.ParseURI(slow.URI)
	if err != nil {
		t.Fatal(err)
	}

	entered, noticed := make(chan struct{}), make(chan struct{})
	r := testClient(prefix, rdb, func(kind storage.Kind, _, bucket string) (storage.Storage, error) {
		if kind == storage.Snap {
			return lateSnaps{store.Bucket(bucket), noticed}, nil
		}
		return racingDeltas{presignBucket{store.Bucket(bucket)}, slowPath, entered, noticed}, nil
	})
	_, err = ReadString(ctx, r.List(ctx, "doc"))
	if err == nil || !strings.Contains(err.Error(), bad.URI) || !strings.Contains(err.Error(), "RemoveDelta") {
		t.Fatalf("the read = %v; want the error of the delta at %s, which failed first", err, bad.URI)
	}
}

// TestRead_ACallersCancellationIsReturnedAsTheStorageSaysIt：调用方放弃时，
// 读取的错误就是它的各次获取对此给出的结果，Lake 不会拿别的东西替换它。
// 调用方可以带着自己的原因取消（context.WithCancelCause）；这时，以
// context 的错误作答的存储仍会被认作一次取消。
func TestRead_ACallersCancellationIsReturnedAsTheStorageSaysIt(t *testing.T) {
	rdb, prefix := redisTestDB(t, 13), testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, stalled := mem.New(), new(atomic.Bool)
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return stalling{presignBucket{store.Bucket(bucket)}, stalled}, nil
	})
	writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"a":1}`)
	stalled.Store(true)

	ctx, cancel := context.WithCancelCause(context.Background())
	time.AfterFunc(20*time.Millisecond, func() { cancel(errors.New("the client went away")) })
	_, err := ReadString(ctx, c.List(ctx, "doc"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("the read = %v; want an error that is context.Canceled", err)
	}
}
