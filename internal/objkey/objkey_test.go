package objkey

import (
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/utils"
)

// 对象路径和 URI 的形状是 Lake 数据规范的一部分：每一个已记录的 delta/snap
// URI 都必须让以后的版本（以及普通的对象存储工具）仍然取得到，所以这些测试
// 把生成出来的确切形式固定下来——让其中任何一个测试失败的改动，都会破坏
// 已经写入数据的部署。

func TestDeltaAndSnapPathShape(t *testing.T) {
	const uuid = "0123456789abcdef0123456789abcdef"
	if got, want := DeltaPath("users", uuid), "users/"+uuid+".dat"; got != want {
		t.Fatalf("DeltaPath = %q, want %q", got, want)
	}
	if got, want := SnapPath("users", "1700000000_42"), "users/1700000000_42.snap"; got != want {
		t.Fatalf("SnapPath = %q, want %q", got, want)
	}
}

// catalog 原样进入路径：对象键逐字节比较，所以只有大小写不同的名字互不
// 相干，多段的名字读起来就是嵌套的文件夹。
func TestCatalogIsThePathVerbatim(t *testing.T) {
	const uuid = "0123456789abcdef0123456789abcdef"
	for _, catalog := range []string{"users", "USERS", "Users", "a-b_c/.d", "A/c42/profile", "_common/c42/profile"} {
		if got, want := DeltaPath(catalog, uuid), catalog+"/"+uuid+".dat"; got != want {
			t.Errorf("DeltaPath(%q) = %q, want %q", catalog, got, want)
		}
	}
	if DeltaPath("users", uuid) == DeltaPath("USERS", uuid) {
		t.Fatal("catalogs differing only in case must not share a path")
	}
}

func TestBuildParseURIRoundTrip(t *testing.T) {
	uri := BuildURI("oss", "my-bucket", "A/c42/profile/x.dat")
	if uri != "oss://my-bucket/A/c42/profile/x.dat" {
		t.Fatalf("BuildURI = %q", uri)
	}
	p, b, path, err := ParseURI(uri)
	if err != nil || p != "oss" || b != "my-bucket" || path != "A/c42/profile/x.dat" {
		t.Fatalf("ParseURI = (%q,%q,%q,%v)", p, b, path, err)
	}
}

func TestParseURIRejectsMalformed(t *testing.T) {
	for _, uri := range []string{
		"",                 // 空
		"oss://",           // 没有 bucket/path
		"oss://bucket",     // 没有 path
		"://bucket/path",   // provider 为空
		"oss:/bucket/path", // 不是 "://"
		"bucket/path",      // 完全没有 scheme
	} {
		if _, _, _, err := ParseURI(uri); err == nil {
			t.Errorf("ParseURI(%q): expected error, got nil", uri)
		}
	}
}

func TestIsDeltaPath(t *testing.T) {
	const uuid = "0123456789abcdef0123456789abcdef"
	if !IsDeltaPath("users", DeltaPath("users", uuid)) {
		t.Fatal("DeltaPath output must be recognised as this catalog's delta")
	}
	for _, bad := range []string{
		DeltaPath("other", uuid),                               // 另一个 catalog
		SnapPath("users", "1700000000_1"),                      // 一个快照
		DeltaPath("users", "short"),                            // uuid 太短
		DeltaPath("users", uuid+"ff"),                          // 太长
		DeltaPath("users", "../"+uuid[3:]),                     // 路径元字符
		DeltaPath("users", "ABCDEF0123456789ABCDEF0123456789"), // 大写十六进制
		DeltaPath("users/nested", uuid),                        // 嵌套 catalog 的对象
		"arbitrary/object.dat",
		"",
	} {
		if IsDeltaPath("users", bad) {
			t.Errorf("IsDeltaPath(users, %q) = true, want false", bad)
		}
	}
	// ……而父 catalog 的对象也不是嵌套 catalog 的对象。
	if IsDeltaPath("users/nested", DeltaPath("users", uuid)) {
		t.Error("a parent catalog's delta must not pass as the nested catalog's")
	}
	if !IsDeltaPath("users/nested", DeltaPath("users/nested", uuid)) {
		t.Error("a nested catalog must recognise its own delta")
	}
}

// Lake 存储的对象的路径，永远不是合法的 catalog 名。一个 catalog 的文件
// 放在以它的名字命名的文件夹里，与它下面各个 catalog 的文件夹并排，所以
// 如果一个名字能等于这样的路径，文件系统后端就得让同一个路径既是文件又是
// 文件夹。
func TestObjectPathsAreNeverCatalogNames(t *testing.T) {
	for _, path := range []string{
		SnapPath("users", "1700000000_42"),
		DeltaPath("users", "0123456789abcdef0123456789abcdef"),
	} {
		if utils.ValidateCatalog(path) == nil {
			t.Errorf("object path %q is accepted as a catalog name", path)
		}
	}
}

// SnapOrder 是快照缓存判断一个 catalog 的哪些快照最新的依据。它必须读得懂
// 保存时生成的名字，并按数值而不是按拼写给截止点排序。
func TestSnapOrder(t *testing.T) {
	oldestToNewest := []string{
		"9_1.snap",
		"1700000000_5.snap",
		"1700000000_12.snap", // 12 > 5，尽管按文本排序时 "12" 排在 "5" 前面
		"1700000001_1.snap",
	}
	var prev [2]uint64
	for i, name := range oldestToNewest {
		order, ok := SnapOrder(name)
		if !ok {
			t.Fatalf("SnapOrder(%q) not recognised", name)
		}
		if i > 0 && slices.Compare(prev[:], order[:]) >= 0 {
			t.Errorf("%q does not sort above %q", name, oldestToNewest[i-1])
		}
		prev = order
	}
	// SnapPath 生成的，就是 SnapOrder 读的。
	if order, ok := SnapOrder(path.Base(SnapPath("acme/c42", "1700000000_42"))); !ok || order != [2]uint64{1700000000, 42} {
		t.Errorf("the file name SnapPath renders reads as %v, %v", order, ok)
	}
	for _, other := range []string{
		"0123456789abcdef0123456789abcdef.dat", "1700000000_5", "1700000000.snap", "_5.snap",
		"1700000000_.snap", "x_5.snap", "1700000000_5-g1.snap", "1700000000_5x.snap",
		"01_5.snap", "+1_5.snap", "1_-5.snap", ".put.123", "",
	} {
		if _, ok := SnapOrder(other); ok {
			t.Errorf("SnapOrder(%q) was recognised as a snapshot", other)
		}
	}
}

// TestShardPrefix：四位小写十六进制数字——key 的 MD5 的前四位——再加
// "~/"；同一个 key 每次都得到同样的结果，没有 key 就什么都没有。
func TestShardPrefix(t *testing.T) {
	if got := ShardPrefix("c42"); got != "e853~/" { // md5("c42") = e853...
		t.Fatalf(`ShardPrefix("c42") = %q, want "e853~/"`, got)
	}
	if got := ShardPrefix(""); got != "" {
		t.Fatalf(`ShardPrefix("") = %q, want no prefix`, got)
	}
	for _, key := range []string{"a", "A/c42", "c42 ", strings.Repeat("x", 1000)} {
		prefix := ShardPrefix(key)
		if len(prefix) != 6 || ShardOf(prefix+"users/x.dat") != prefix || prefix != ShardPrefix(key) {
			t.Errorf("ShardPrefix(%q) = %q", key, prefix)
		}
	}
}

// TestAShardIsNeverTakenForACatalog："2024" 是一个 catalog 段，同时也是
// 四位十六进制数字。正是分片数字后面的 "~"，让 "2024/report" 是 catalog
// 本身，而 "2024~/report" 是某个分片下的 catalog "report"，这样其中一个
// 的 handle 就绝不可能指到另一个的对象。
func TestAShardIsNeverTakenForACatalog(t *testing.T) {
	uuid := strings.Repeat("a", 32)
	plain := DeltaPath("2024/report", uuid)
	sharded := "2024~/" + DeltaPath("report", uuid)

	if ShardOf(plain) != "" || ShardOf(sharded) != "2024~/" {
		t.Fatalf("ShardOf = %q and %q; want none and the shard", ShardOf(plain), ShardOf(sharded))
	}
	if !IsDeltaPath("2024/report", plain) || IsDeltaPath("report", plain) {
		t.Errorf("%s must be an object of the catalog 2024/report only", plain)
	}
	if !IsDeltaPath("report", sharded) || IsDeltaPath("2024/report", sharded) || IsDeltaPath("2024~/report", sharded) {
		t.Errorf("%s must be an object of the catalog report only", sharded)
	}
	// 在另一个 catalog 的对象前面加上分片，并不会让它变成这个 catalog 的对象。
	if IsDeltaPath("users", ShardPrefix("c42")+DeltaPath("other", uuid)) {
		t.Error("a sharded object of another catalog was accepted")
	}
	// 两个分片不算一个分片，只是长得像分片的东西也不算。
	for _, path := range []string{
		"2024~/beef~/report/" + uuid + ".dat",
		"202~/report/" + uuid + ".dat", "20245~/report/" + uuid + ".dat",
		"ABCD~/report/" + uuid + ".dat", "2024~report/" + uuid + ".dat", "~/report/" + uuid + ".dat",
	} {
		if IsDeltaPath("report", path) {
			t.Errorf("%s was accepted as an object of the catalog report", path)
		}
	}
	// 任何对象路径都不是 catalog 名，带不带分片都一样。
	for _, path := range []string{plain, sharded, "2024~/" + SnapPath("report", "1700000000_1")} {
		if !strings.ContainsAny(path, ".~") {
			t.Errorf("%s could be a catalog name", path)
		}
	}
}
