package file

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
)

// TestPutGet: an object lands at root/bucket/path, with the directories of
// its catalog name created on the way, and reads back as written.
func TestPutGet(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	b := New(root).Bucket("snaps")
	const path = "acme/c42/orders/1700000000_5.snap"

	if err := b.Put(ctx, path, []byte(`{"a":1}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	onDisk, err := os.ReadFile(filepath.Join(root, "snaps", "acme", "c42", "orders", "1700000000_5.snap"))
	if err != nil || string(onDisk) != `{"a":1}` {
		t.Fatalf("file on disk = %q, %v", onDisk, err)
	}
	if got, err := b.Get(ctx, path); err != nil || string(got) != `{"a":1}` {
		t.Fatalf("Get = %q, %v", got, err)
	}
}

// TestPutReplacesAndLeavesNoTemporaryFile: a second Put of the same path
// replaces the object, and the directory holds that one file only.
func TestPutReplacesAndLeavesNoTemporaryFile(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	b := New(root).Bucket("snaps")
	for _, body := range []string{`{"v":1}`, `{"v":2}`} {
		if err := b.Put(ctx, "users/1_1.snap", []byte(body)); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	if got, _ := b.Get(ctx, "users/1_1.snap"); string(got) != `{"v":2}` {
		t.Fatalf("Get = %q, want the second body", got)
	}
	entries, err := os.ReadDir(filepath.Join(root, "snaps", "users"))
	if err != nil || len(entries) != 1 || entries[0].Name() != "1_1.snap" {
		t.Fatalf("directory = %v, %v; want only 1_1.snap", entries, err)
	}
	if info, _ := entries[0].Info(); info.Mode().Perm() != 0o644 {
		t.Errorf("file mode = %v, want 0644 so other readers of a shared tree can open it", info.Mode().Perm())
	}
}

// TestGetMissing: a missing object is an error a caller can recognise.
func TestGetMissing(t *testing.T) {
	_, err := New(t.TempDir()).Bucket("snaps").Get(context.Background(), "users/1_1.snap")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want fs.ErrNotExist", err)
	}
}

// TestRefusesPathsOutsideTheStore: neither the bucket nor the object path may
// leave the root, for a read or for a write.
func TestRefusesPathsOutsideTheStore(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	outside := filepath.Join(filepath.Dir(root), "outside.snap")
	for _, tc := range []struct{ bucket, path string }{
		{"snaps", "../outside.snap"},
		{"snaps", "users/../../outside.snap"},
		{"snaps", outside},
		{"snaps", ""},
		{"..", "outside.snap"},
		{"", "users/1_1.snap"},
	} {
		b := New(root).Bucket(tc.bucket)
		if err := b.Put(ctx, tc.path, []byte("x")); err == nil {
			t.Errorf("Put(%q, %q) was accepted", tc.bucket, tc.path)
		}
		if _, err := b.Get(ctx, tc.path); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Get(%q, %q) = %v, want a refusal", tc.bucket, tc.path, err)
		}
	}
	if _, err := os.Stat(outside); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a file was written outside the root: %v", err)
	}
}

// TestNoPresign: a filesystem cannot presign, so NewWriteHandle refuses this
// backend as a delta target.
func TestNoPresign(t *testing.T) {
	if _, ok := New(t.TempDir()).Bucket("snaps").(storage.Presigner); ok {
		t.Fatal("the file backend must not claim presign support")
	}
}

// TestDeleteAndList: a bucket lists the files directly inside a directory —
// not the directories of the catalogs below it, not the temporary file of a
// write in progress — and deletes one file at a time; deleting what is not
// there is not an error, and neither call leaves the root.
func TestDeleteAndList(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	b := New(root).Bucket("snaps")
	for path, body := range map[string]string{
		"users/1_1.snap":        "12345",
		"users/2_1.snap":        "1",
		"users/orders/1_1.snap": "below",
	} {
		if err := b.Put(ctx, path, []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "snaps", "users", ".put.123"), []byte("half"), 0o644); err != nil {
		t.Fatal(err)
	}

	objs, err := b.(storage.Lister).List(ctx, "users")
	if err != nil || len(objs) != 2 {
		t.Fatalf("List = %+v, %v; want the two snapshot files", objs, err)
	}
	for _, o := range objs {
		if o.Path != "users/1_1.snap" && o.Path != "users/2_1.snap" {
			t.Errorf("unexpected entry %q", o.Path)
		}
		if o.Path == "users/1_1.snap" && o.Size != 5 {
			t.Errorf("%s: Size = %d, want 5", o.Path, o.Size)
		}
		if time.Since(o.ModTime) > time.Minute || o.ModTime.IsZero() {
			t.Errorf("%s: ModTime = %v", o.Path, o.ModTime)
		}
	}
	if objs, err := b.(storage.Lister).List(ctx, "nobody"); err != nil || len(objs) != 0 {
		t.Fatalf("List of a directory that does not exist = %v, %v", objs, err)
	}

	d := b.(storage.Deleter)
	if err := d.Delete(ctx, "users/1_1.snap"); err != nil {
		t.Fatal(err)
	}
	if err := d.Delete(ctx, "users/1_1.snap"); err != nil {
		t.Fatalf("deleting a missing file: %v", err)
	}
	if _, err := b.Get(ctx, "users/1_1.snap"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Get after the delete = %v, want not found", err)
	}
	if _, err := b.Get(ctx, "users/orders/1_1.snap"); err != nil {
		t.Fatalf("the catalog below lost its file: %v", err)
	}
	if err := d.Delete(ctx, "../outside"); err == nil {
		t.Error("a delete outside the root was accepted")
	}
	if _, err := b.(storage.Lister).List(ctx, ".."); err == nil {
		t.Error("a list outside the root was accepted")
	}
}
