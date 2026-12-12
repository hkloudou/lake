package lake

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
)

// TestWriteReadRoundTrip 对着真实的 Redis 走一遍新模型的完整流程：
// NewWriteHandle（预签名）→ 直接上传 → WriteNotify（URI 记在 delta 里）
// → List → Read（解析 URI → 获取 → 合并）。Redis 连不上时跳过。
func TestWriteReadRoundTrip(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	write := func(path string, mt MergeType, body string) {
		t.Helper()
		if h := writeDelta(t, c, store, "users", path, mt, body); !strings.HasPrefix(h.URI, "mem://data/users/") {
			t.Fatalf("handle URI = %q, want it under mem://data/users/", h.URI)
		}
	}

	write("/", MergeTypeReplace, `{"name":"Alice","age":30}`)
	write("/profile", MergeTypeRFC7396, `{"city":"NYC","age":31}`)

	list := c.List(ctx, "users")
	if list.Err != nil {
		t.Fatalf("List: %v", list.Err)
	}
	got, err := ReadString(ctx, list)
	if err != nil {
		t.Fatalf("ReadString: %v", err)
	}
	if want := `{"name":"Alice","age":30,"profile":{"city":"NYC","age":31}}`; got != want {
		t.Errorf("doc = %s, want %s", got, want)
	}

	// ReadString 触发了一次异步的快照保存（WithSnapTarget）。等它被写入索引，
	// 既是为了走到这条路径，也是为了让它对 "<prefix>:s" 的写入在清理之前落地
	// （否则一个发出后就不管的 goroutine 会在 Cleanup 之后写入）。
	if !waitFor(func() bool { s, _ := liveSnap(ctx, c, "users"); return s != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
	}
}

// TestNewWriteHandle_RejectsInvalidMergeType：合并类型被签名进上传，并从
// 对象上读回，所以检查它的唯一地方就是签发 handle 的地方——在解析或签名
// 任何东西之前。
// TestWrite_SlashIsTheOnlySeparatorOfAPath 走完整个流程——handle、上传、
// notify、读取——所用的路径只在 "." 和 "/" 上有差别："/a.b" 是名为 "a.b"
// 的成员，"/a/b" 是 "a" 的成员 "b"，每次写入都落在各自的位置上。以数字
// 开头的段在申请 handle 时就被拒绝：路径从不指向数组的元素，而 "/items/0"
// 读起来却像是在指向数组的元素。
func TestWrite_SlashIsTheOnlySeparatorOfAPath(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"items":[7,8]}`)
	writeDelta(t, c, store, "doc", "/a/b", MergeTypeReplace, `1`)
	writeDelta(t, c, store, "doc", "/a.b", MergeTypeReplace, `2`)
	writeDelta(t, c, store, "doc", "/a-b", MergeTypeRFC7396, `{"v1.2":3}`)
	writeDelta(t, c, store, "doc", "/a.b", MergeTypeRFC7396, `{"x":4}`)

	got, err := ReadString(ctx, c.List(ctx, "doc"))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"items":[7,8],"a":{"b":1},"a.b":{"x":4},"a-b":{"v1.2":3}}`; got != want {
		t.Fatalf("doc = %s, want %s", got, want)
	}

	for _, path := range []string{"/items/0", "/0", "/1.2", "/a/-b", "/.a", "/a~b", "/a b"} {
		if _, err := beginWrite(c, WriteRequest{Catalog: "doc", Path: path, MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}); err == nil {
			t.Errorf("a handle was issued for the path %q", path)
		}
	}
}

func TestNewWriteHandle_RejectsInvalidMergeType(t *testing.T) {
	for _, mt := range []MergeType{0, 3, -1} { // 0 表示请求没有设置类型
		_, err := NewWriteHandle(context.Background(), WriteRequest{
			Catalog: "users", Path: "/", MergeType: mt, Provider: "mem", Bucket: "data",
		}, failingResolver)
		if err == nil || !strings.Contains(err.Error(), "invalid mergeType") {
			t.Fatalf("mergeType %d: expected invalid mergeType error, got %v", mt, err)
		}
	}
}

// testUUID 是一个格式正确（32 位小写十六进制）的 UUID 段，用于那些必须
// 通过 URI 绑定检查、走到后面某个校验步骤的 delta 路径。
const testUUID = "0123456789abcdef0123456789abcdef"

func TestWriteNotify_RejectsMalformedURIBeforeRedis(t *testing.T) {
	c := newDeadClient(t)
	err := c.WriteNotify(context.Background(), &WriteHandle{
		Catalog: "users",
		URI:     "oops",
	})
	if err == nil {
		t.Fatal("expected invalid storage URI error, got nil")
	}
	if !strings.Contains(err.Error(), "invalid storage URI") {
		t.Fatalf("expected invalid storage URI error, got %v", err)
	}
}

// TestWriteNotify_RejectsForeignURI：handle 会经过不可信的客户端往返一趟，
// 所以 Notify 必须拒绝对象路径不是该 handle 自己 catalog 的 delta 路径的
// URI——另一个 catalog 的对象、自由格式的路径、快照，或者 UUID 段格式
// 不正确的 delta 路径（这个段是路径里唯一的自由文本，所以它必须恰好是
// 32 位小写十六进制）。
func TestWriteNotify_RejectsForeignURI(t *testing.T) {
	c := newDeadClient(t)
	for _, uri := range []string{
		"mem://data/" + objkey.DeltaPath("other-catalog", testUUID), // 另一个 catalog 的对象
		"mem://data/arbitrary/object.dat",                           // 自由格式的路径
		"mem://data/" + objkey.SnapPath("users", "1700000000_1"),    // 是快照，不是 delta
		"mem://data/" + objkey.DeltaPath("users", "short"),
		"mem://data/" + objkey.DeltaPath("users", strings.Repeat("g", 32)),
		"mem://data/" + objkey.DeltaPath("users", testUUID+"ff"),
		"mem://data/" + objkey.DeltaPath("users", "../"+testUUID[3:]),
	} {
		err := c.WriteNotify(context.Background(), &WriteHandle{
			Catalog: "users",
			URI:     uri,
		})
		if err == nil || !strings.Contains(err.Error(), "is not a delta object") {
			t.Fatalf("uri %q: expected not-a-delta error, got %v", uri, err)
		}
	}
	// NewWriteHandle 签发的那种确切形式能通过这项检查（之后只会因为 Redis
	// 连不上而失败）。
	err := c.WriteNotify(context.Background(), &WriteHandle{
		Catalog: "users",
		URI:     "mem://data/" + objkey.DeltaPath("users", testUUID),
	})
	if err == nil || strings.Contains(err.Error(), "is not a delta object") {
		t.Fatalf("well-formed delta URI must pass the binding check, got %v", err)
	}
}

// TestNewWriteHandle_RejectsAmbiguousProviderBucket：provider 和 bucket
// 嵌在 delta 的 URI "provider://bucket/path" 里，ParseURI 在第一个 "://"
// 和第一个 "/" 处切分它——任一部分里出现 "/" 或 ":"，都会让记录下来的
// 定位符解析到另一个对象，而不是预签名的那个。NewWriteHandle 必须在
// 预签名任何东西之前拒绝这样的名字。
func TestNewWriteHandle_RejectsAmbiguousProviderBucket(t *testing.T) {
	for _, tc := range []struct{ provider, bucket string }{
		{"oss/x", "data"},   // provider 里有 "/"
		{"oss:x", "data"},   // provider 里有 ":"（会嵌进 "://"）
		{"oss", "data/sub"}, // bucket 里有 "/" → ParseURI 把它当作路径吃掉
		{"oss", "data:1"},   // bucket 里有 ":"
		{"oss", "da|ta"},    // 在字符集之外
		{".oss", "data"},    // 以点开头
		{"oss", "-data"},    // 以短横线开头
	} {
		_, err := NewWriteHandle(context.Background(), WriteRequest{
			Catalog: "users", Path: "/", MergeType: MergeTypeReplace,
			Provider: tc.provider, Bucket: tc.bucket,
		}, failingResolver)
		if err == nil || !strings.Contains(err.Error(), "invalid storage") {
			t.Fatalf("provider=%q bucket=%q: expected invalid storage error, got %v", tc.provider, tc.bucket, err)
		}
	}
}

// TestWriteNotify_RejectsAmbiguousURIParts：handle 的 URI 是不可信的
// 输入，被原样记入索引，读取时又把从中解析出的 provider/bucket 交给
// Resolver——所以即使路径部分绑定正确，notify 也要求这两者符合
// NewWriteHandle 的字符集。
func TestWriteNotify_RejectsAmbiguousURIParts(t *testing.T) {
	c := newDeadClient(t)
	for _, uri := range []string{
		"me:m://data/" + objkey.DeltaPath("users", testUUID), // provider 里有 ":"
		"mem://da|ta/" + objkey.DeltaPath("users", testUUID), // bucket 里有 "|"
	} {
		err := c.WriteNotify(context.Background(), &WriteHandle{
			Catalog: "users",
			URI:     uri,
		})
		if err == nil || !strings.Contains(err.Error(), "invalid storage") {
			t.Fatalf("uri %q: expected invalid storage error, got %v", uri, err)
		}
	}
}

func TestNewWriteHandle_ZeroTTLUsesDefaultTTL(t *testing.T) {
	var got time.Duration
	rec := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return ttlRecorder{&got}, nil
	}
	if _, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
	}, rec, WithUploadTTL(0)); err != nil {
		t.Fatalf("NewWriteHandle: %v", err)
	}
	if got != 15*time.Minute {
		t.Fatalf("presign TTL = %v, want the 15m default", got)
	}
}

// ttlRecorder 是一个能预签名的 Storage，它记录被要求使用的 TTL。
type ttlRecorder struct{ ttl *time.Duration }

func (ttlRecorder) Get(context.Context, string) ([]byte, error) { return nil, nil }
func (ttlRecorder) Put(context.Context, string, []byte) error   { return nil }
func (ttlRecorder) GetWithMeta(context.Context, string) ([]byte, map[string]string, error) {
	return nil, nil, nil
}
func (r ttlRecorder) PresignPut(_ context.Context, _ string, o storage.PresignOptions) (storage.PresignedUpload, error) {
	*r.ttl = o.TTL
	return storage.PresignedUpload{URL: "x://upload", Method: "PUT"}, nil
}

// TestNewWriteHandle_SignsWhatTheWriteDoes：字段路径和合并类型放进上传
// 的已签名元数据里，别处都没有：handle 只带 catalog 和对象的 URI，所以
// 拿着它的人谁也改不了这次写入做什么。
func TestNewWriteHandle_SignsWhatTheWriteDoes(t *testing.T) {
	var signed map[string]string
	h, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog: "users", Path: "/profile/name", MergeType: MergeTypeRFC7396, Provider: "mem", Bucket: "data",
	}, func(storage.Kind, string, string) (storage.Storage, error) { return metaRecorder{&signed}, nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(signed) != 2 || signed["path"] != "/profile/name" || signed["merge-type"] != "2" {
		t.Fatalf("signed metadata = %v; want the path and the merge type", signed)
	}
	js, _ := json.Marshal(h)
	if got := string(js); strings.Contains(got, "profile") || strings.Contains(got, "mergeType") {
		t.Fatalf("handle = %s; the path and the merge type must not travel in it", got)
	}
	if !strings.HasPrefix(h.URI, "mem://data/users/") || h.Catalog != "users" {
		t.Fatalf("handle = %+v", h)
	}
}

type metaRecorder struct{ signed *map[string]string }

func (metaRecorder) Get(context.Context, string) ([]byte, error) { return nil, nil }
func (metaRecorder) Put(context.Context, string, []byte) error   { return nil }
func (metaRecorder) GetWithMeta(context.Context, string) ([]byte, map[string]string, error) {
	return nil, nil, nil
}
func (r metaRecorder) PresignPut(_ context.Context, _ string, o storage.PresignOptions) (storage.PresignedUpload, error) {
	*r.signed = o.UserMetadata
	return storage.PresignedUpload{URL: "x://upload", Method: "PUT"}, nil
}

// TestNewWriteHandle_NeedsABackendThatReturnsMetadata：一个能接收上传、
// 却不能把元数据交回来的后端，会接受任何读取都永远无法应用的写入。这种
// 情况在签发 handle 时就被拒绝。
func TestNewWriteHandle_NeedsABackendThatReturnsMetadata(t *testing.T) {
	_, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
	}, func(storage.Kind, string, string) (storage.Storage, error) { return presignOnly{}, nil })
	if !errors.Is(err, storage.ErrMetaNotSupported) {
		t.Fatalf("NewWriteHandle = %v, want ErrMetaNotSupported", err)
	}
}

type presignOnly struct{}

func (presignOnly) Get(context.Context, string) ([]byte, error) { return nil, nil }
func (presignOnly) Put(context.Context, string, []byte) error   { return nil }
func (presignOnly) PresignPut(context.Context, string, storage.PresignOptions) (storage.PresignedUpload, error) {
	return storage.PresignedUpload{URL: "x://upload", Method: "PUT"}, nil
}

func TestNewWriteHandle_NilResolverIsAnError(t *testing.T) {
	req := WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}
	if _, err := NewWriteHandle(context.Background(), req, nil); err == nil {
		t.Fatal("nil resolver must be an error, not a panic")
	}
}

// TestNewWriteHandle_RequiresPresigner：没有预签名能力的后端（内存后端）
// 无法开始一次写入。
func TestNewWriteHandle_RequiresPresigner(t *testing.T) {
	req := WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}
	if _, err := NewWriteHandle(context.Background(), req, memResolver()); err != ErrPresignNotSupported {
		t.Fatalf("err = %v, want ErrPresignNotSupported", err)
	}
}

func TestCatalogValidation_NewWriteHandle(t *testing.T) {
	_, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog:   "/leading-slash",
		Path:      "/x",
		MergeType: MergeTypeReplace,
	}, failingResolver)
	if !isValidationErr(err) {
		t.Fatalf("expected catalog validation error, got %v", err)
	}
}

func TestCatalogValidation_AcceptsHierarchy(t *testing.T) {
	// 内部的 "/" 是允许的。这次调用会在后面失败（缺少 Provider/Bucket），
	// 但不是在 catalog 校验这一步失败。
	_, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog:   "tenantA/users",
		Path:      "/x",
		MergeType: MergeTypeReplace,
	}, failingResolver)
	if isValidationErr(err) {
		t.Fatalf("internal / should be allowed; got validation error: %v", err)
	}
	if err == nil {
		t.Fatal("expected non-validation error (missing provider), got nil")
	}
}

// TestWriteNotify_IdempotentRetry 固定重试的契约：一个 handle 的 Notify
// 成功了，但响应丢失，客户端会重试它，重试可能发生在其他写入落地之后。
// 重试必须返回成功，而且不追加第二个 delta——否则重试的 body 会得到比
// 中间那些写入更新的 tsSeq，悄悄覆盖它们。只要这次写入还在日志里，不管
// 有没有被做进快照，这一点都成立。一旦运维人员把它移除，这个 handle 就会
// 再次提交，成为一次新的写入。
func TestWriteNotify_IdempotentRetry(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))

	begin := func(body string) *WriteHandle {
		t.Helper()
		h, err := beginWrite(c, WriteRequest{
			Catalog: "acct", Path: "/x", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
		})
		if err != nil {
			t.Fatalf("NewWriteHandle: %v", err)
		}
		if err := upload(store, h, body); err != nil {
			t.Fatalf("upload: %v", err)
		}
		return h
	}

	hA := begin(`1`)
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("Notify A: %v", err)
	}
	hB := begin(`2`)
	if err := c.WriteNotify(ctx, hB); err != nil {
		t.Fatalf("Notify B: %v", err)
	}
	// 客户端始终没看到 A 的响应，在 B 落地之后重试 A。
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("retried Notify A must succeed: %v", err)
	}

	list := c.List(ctx, "acct")
	if list.Err != nil {
		t.Fatal(list.Err)
	}
	if len(list.Entries) != 2 {
		t.Fatalf("entries = %d, want 2 (the retry must not append)", len(list.Entries))
	}
	got, err := ReadString(ctx, list)
	if err != nil {
		t.Fatal(err)
	}
	if got != `{"x":2}` {
		t.Fatalf("doc = %s, want /x=2 (B must not be overwritten by A's retry)", got)
	}

	// 一次读取给这个 catalog 做了快照；条目仍留在日志里，之后到来的重试
	// 仍然是同一次写入。
	if _, err := c.saveSnapshot(ctx, "acct", "", list.Entries[1].TsSeq, []byte(got)); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("retried Notify A after a snapshot: %v", err)
	}
	after := c.List(ctx, "acct")
	if after.Err != nil || after.LatestSnap == nil || len(after.Entries) != 0 {
		t.Fatalf("after the snapshot and a retry: %+v; want nothing past the snapshot", after)
	}

	// 被运维人员移除的写入已不在日志里：它的 handle 会把它再提交一次，
	// 这时它就是最新的写入。
	if removed, err := c.RemoveDelta(ctx, "acct", list.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("Notify A after removal: %v", err)
	}
	again := c.List(ctx, "acct")
	if again.Err != nil || len(again.Entries) != 1 || again.Entries[0].URI != hA.URI || again.Entries[0].TsSeq.Score() <= list.Entries[1].TsSeq.Score() {
		t.Fatalf("after the removal and a retry: %+v; want A committed again, after B", again.Entries)
	}
}

// TestNotifyMonotonicAcrossClockRegression 固定分配器的下限：Redis 的
// 时钟向后回拨时（故障切换到一个落后的副本、NTP 跳变），不能分配出
// 小于或等于任何已发出值的 tsSeq——重复会破坏 RemoveDelta 的定位和合并
// 顺序，而低于快照截止点的 score 会让一次已确认的写入对每次读取都不可见
// （对运维人员修剪到该快照为止的任何操作也不可见）。
func TestNotifyMonotonicAcrossClockRegression(t *testing.T) {
	c, store, ctx := newMemClient(t)

	// 模拟“时钟曾经快了 1h”：预置一个位于未来的分配器值，就像它是在时钟
	// 向后回拨 1 小时之前发出的。
	future := time.Now().Unix() + 3600
	if err := redisOf(c).Set(ctx, keyOf(c, ":seq:users"),
		index.TimeSeqID{Timestamp: future, SeqID: 41}.String(), 0).Err(); err != nil {
		t.Fatal(err)
	}

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":1}`)
	list := c.List(ctx, "users")
	if list.Err != nil || len(list.Entries) != 1 {
		t.Fatalf("List: err=%v entries=%d", list.Err, len(list.Entries))
	}
	got := list.Entries[0].TsSeq
	if got.Timestamp != future || got.SeqID != 42 {
		t.Fatalf("tsSeq = %s, want %d_42 (continuation after the planted floor)", got, future)
	}

	// 分配器过期时的下限：一个不维护分配器的写入方（滚动部署中的旧版本
	// 二进制）可能已经追加了比分配器记录的更新的 delta。下一次分配仍然必须
	// 排在最新的可见 delta 之后，绝不能只排在过期的分配器之后。
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":2}`)
	newest := c.List(ctx, "users").Entries[1].TsSeq
	stale := index.TimeSeqID{Timestamp: newest.Timestamp - 3600, SeqID: 1}
	if err := redisOf(c).Set(ctx, keyOf(c, ":seq:users"), stale.String(), 0).Err(); err != nil {
		t.Fatal(err)
	}
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":3}`)
	list = c.List(ctx, "users")
	if list.Err != nil || len(list.Entries) != 3 {
		t.Fatalf("List after stale allocator: err=%v entries=%d", list.Err, len(list.Entries))
	}
	got3 := list.Entries[2].TsSeq
	if !(got3.Timestamp > newest.Timestamp || (got3.Timestamp == newest.Timestamp && got3.SeqID > newest.SeqID)) {
		t.Fatalf("tsSeq %s does not sort after the newest visible delta %s (stale allocator trusted alone)", got3, newest)
	}

	// 快照截止点的下限：即使分配器的键没了（已过期），一次写入也必须严格
	// 排在快照的边界之后，否则它就读不到。
	stop := index.TimeSeqID{Timestamp: time.Now().Unix() + 7200, SeqID: 7}
	newHistory(t, c, store).snap("users2", -2*time.Hour, 7, `{}`, true)
	writeDelta(t, c, store, "users2", "/", MergeTypeReplace, `{"n":2}`)
	list2 := c.List(ctx, "users2")
	if list2.Err != nil {
		t.Fatal(list2.Err)
	}
	if len(list2.Entries) != 1 {
		t.Fatalf("the write is invisible: %d entries past the snap stop", len(list2.Entries))
	}
	if s := list2.Entries[0].TsSeq; !(s.Timestamp > stop.Timestamp || (s.Timestamp == stop.Timestamp && s.SeqID > stop.SeqID)) {
		t.Fatalf("tsSeq %s does not sort after snap stop %s", s, stop)
	}
}

// TestShard：指定了分片的写入，其对象存放在该分片的前缀下，截止于它的
// 快照也存放在那里，读取方不需要被告知任何事。catalog 的命名、读取和
// 提交都和以前一样；不带分片的写入还是去它一直去的地方，截止于它的快照
// 也是如此。
func TestShard(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	const catalog = "acme/c42/orders"
	write := func(shard, body string) *WriteHandle {
		t.Helper()
		h, err := beginWrite(c, WriteRequest{
			Catalog: catalog, Path: "/", MergeType: MergeTypeRFC7396, Provider: "mem", Bucket: "data", Shard: shard,
		})
		if err != nil {
			t.Fatalf("NewWriteHandle: %v", err)
		}
		if err := upload(store, h, body); err != nil {
			t.Fatal(err)
		}
		if err := c.WriteNotify(ctx, h); err != nil {
			t.Fatalf("WriteNotify: %v", err)
		}
		return h
	}
	// readAndSnapshot 读取这个 catalog，并返回这次读取保存的快照。
	readAndSnapshot := func(want string) *SnapInfo {
		t.Helper()
		list := c.List(ctx, catalog)
		if got, err := ReadString(ctx, list); err != nil || got != want {
			t.Fatalf("read = %s, %v; want %s", got, err, want)
		}
		stop := list.Entries[len(list.Entries)-1].TsSeq
		var snap *SnapInfo
		if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, catalog); return snap != nil && snap.StopTsSeq == stop }) {
			t.Fatal("the read's snapshot was not published")
		}
		return snap
	}

	h := write("c42", `{"a":1}`)
	if !strings.HasPrefix(h.URI, "mem://data/e853~/"+catalog+"/") {
		t.Fatalf("URI = %s; want the object under the shard of c42, in front of the catalog", h.URI)
	}
	if snap := readAndSnapshot(`{"a":1}`); !strings.HasPrefix(snap.URI, "mem://snaps/e853~/"+catalog+"/") || !exists(store, snap.URI) {
		t.Fatalf("snapshot = %s; want it under the shard of the write it stops at", snap.URI)
	}

	plain := write("", `{"b":2}`)
	if !strings.HasPrefix(plain.URI, "mem://data/"+catalog+"/") {
		t.Fatalf("URI = %s; want no prefix without a shard", plain.URI)
	}
	if snap := readAndSnapshot(`{"a":1,"b":2}`); !strings.HasPrefix(snap.URI, "mem://snaps/"+catalog+"/") {
		t.Fatalf("snapshot = %s; want no prefix when the write it stops at has none", snap.URI)
	}

	// 分片不会放宽 handle 可以指名的东西：这个 catalog 的对象。
	stolen := *h
	stolen.Catalog = "acme/c43/orders"
	if err := c.WriteNotify(ctx, &stolen); err == nil || !strings.Contains(err.Error(), "is not a delta object") {
		t.Fatalf("a sharded object of another catalog was committed: %v", err)
	}
}

// TestNewWriteHandle_AResolverThatReturnsNothing：既不返回存储也不返回
// 错误，是 Resolver 的过失；错误信息会这样说，而不是说后端不能预签名。
func TestNewWriteHandle_AResolverThatReturnsNothing(t *testing.T) {
	resolve := func(storage.Kind, string, string) (storage.Storage, error) { return nil, nil }
	_, err := NewWriteHandle(context.Background(), WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}, resolve)
	if err == nil || errors.Is(err, ErrPresignNotSupported) || !strings.Contains(err.Error(), "nil storage") {
		t.Fatalf("NewWriteHandle = %v, want an error about the nil storage", err)
	}
}
