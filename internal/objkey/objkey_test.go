package objkey

import (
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
	if got, want := IndexPath("users", "1700000000_42"), "users/1700000000_42.idx"; got != want {
		t.Fatalf("IndexPath = %q, want %q", got, want)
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
		SnapPath("users", "1700000000_42-g3"),
		DeltaPath("users", "0123456789abcdef0123456789abcdef"),
		IndexPath("users", "1700000000_42"),
	} {
		if utils.ValidateCatalog(path) == nil {
			t.Errorf("object path %q is accepted as a catalog name", path)
		}
	}
}
