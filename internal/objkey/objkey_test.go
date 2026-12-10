package objkey

import (
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/utils"
)

// The object path and URI shapes are part of Lake's DATA SPEC: every recorded
// delta/snap URI must stay fetchable by future versions (and by plain
// object-store tooling), so these tests pin the exact rendered forms — a change
// that breaks one of them breaks already-written deployments.

func TestDeltaAndSnapPathShape(t *testing.T) {
	const uuid = "0123456789abcdef0123456789abcdef"
	if got, want := DeltaPath("users", uuid), "users/"+uuid+".dat"; got != want {
		t.Fatalf("DeltaPath = %q, want %q", got, want)
	}
	if got, want := SnapPath("users", "1700000000_42"), "users/1700000000_42.snap"; got != want {
		t.Fatalf("SnapPath = %q, want %q", got, want)
	}
}

// The catalog goes into the path as it is: object keys are compared byte for
// byte, so names differing only in case stay apart, and a multi-segment name
// reads as nested folders.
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
		"",                 // empty
		"oss://",           // no bucket/path
		"oss://bucket",     // no path
		"://bucket/path",   // empty provider
		"oss:/bucket/path", // not a "://"
		"bucket/path",      // no scheme at all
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
		DeltaPath("other", uuid),                               // another catalog
		SnapPath("users", "1700000000_1"),                      // a snap
		DeltaPath("users", "short"),                            // uuid too short
		DeltaPath("users", uuid+"ff"),                          // too long
		DeltaPath("users", "../"+uuid[3:]),                     // path metacharacters
		DeltaPath("users", "ABCDEF0123456789ABCDEF0123456789"), // uppercase hex
		DeltaPath("users/nested", uuid),                        // a nested catalog's object
		"arbitrary/object.dat",
		"",
	} {
		if IsDeltaPath("users", bad) {
			t.Errorf("IsDeltaPath(users, %q) = true, want false", bad)
		}
	}
	// ...and the parent's object is not the nested catalog's either.
	if IsDeltaPath("users/nested", DeltaPath("users", uuid)) {
		t.Error("a parent catalog's delta must not pass as the nested catalog's")
	}
	if !IsDeltaPath("users/nested", DeltaPath("users/nested", uuid)) {
		t.Error("a nested catalog must recognise its own delta")
	}
}

// The path of an object Lake stores is never a valid catalog name. A
// catalog's files sit in the folder of its name, beside the folders of the
// catalogs below it, so if a name could equal such a path, a filesystem
// backend would need one path to be a file and a folder at once.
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

// SnapOrder is how a snapshot cache tells which of a catalog's snapshots are
// the newest. It must read the name a save produces and order stops by
// number, not by spelling.
func TestSnapOrder(t *testing.T) {
	oldestToNewest := []string{
		"9_1.snap",
		"1700000000_5.snap",
		"1700000000_12.snap", // 12 > 5, though "12" sorts before "5" as text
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
	// What SnapPath renders is what SnapOrder reads.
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

// TestShardPrefix: four lower-case hex digits — the first of the key's MD5 —
// then "~/", the same for the same key every time, and nothing for no key.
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

// TestAShardIsNeverTakenForACatalog: "2024" is a catalog segment, and it is
// four hex digits. The "~" after a shard's digits is what keeps
// "2024/report" the catalog and "2024~/report" the catalog "report" under a
// shard, so that a handle of one can never name an object of the other.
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
	// A shard in front of another catalog's object does not make it this one's.
	if IsDeltaPath("users", ShardPrefix("c42")+DeltaPath("other", uuid)) {
		t.Error("a sharded object of another catalog was accepted")
	}
	// Two shards are not one, and neither is anything that only resembles it.
	for _, path := range []string{
		"2024~/beef~/report/" + uuid + ".dat",
		"202~/report/" + uuid + ".dat", "20245~/report/" + uuid + ".dat",
		"ABCD~/report/" + uuid + ".dat", "2024~report/" + uuid + ".dat", "~/report/" + uuid + ".dat",
	} {
		if IsDeltaPath("report", path) {
			t.Errorf("%s was accepted as an object of the catalog report", path)
		}
	}
	// No object path is a catalog name, with a shard or without one.
	for _, path := range []string{plain, sharded, "2024~/" + SnapPath("report", "1700000000_1")} {
		if !strings.ContainsAny(path, ".~") {
			t.Errorf("%s could be a catalog name", path)
		}
	}
}
