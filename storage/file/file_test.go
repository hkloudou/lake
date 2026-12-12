package file

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/hkloudou/lake/v3/storage"
)

// TestPutGet：对象落在 root/bucket/path，途中创建其 catalog 名对应的各级
// 目录，读回来与写入的一致。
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

// TestPutReplacesAndLeavesNoTemporaryFile：对同一路径的第二次 Put 替换
// 该对象，目录里只有这一个文件。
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

// TestGetMissing：对象缺失是一个调用方能够识别的错误。
func TestGetMissing(t *testing.T) {
	_, err := New(t.TempDir()).Bucket("snaps").Get(context.Background(), "users/1_1.snap")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want fs.ErrNotExist", err)
	}
}

// TestRefusesPathsOutsideTheStore：无论读取还是写入，bucket 和对象路径都不得
// 离开根目录。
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

// TestNoPresign：文件系统无法预签名，所以 NewWriteHandle 拒绝把这个后端用作
// delta 的目标。
func TestNoPresign(t *testing.T) {
	if _, ok := New(t.TempDir()).Bucket("snaps").(storage.Presigner); ok {
		t.Fatal("the file backend must not claim presign support")
	}
}

// TestDelete：bucket 一次删除一个文件；删除不存在的东西不算错误，删除也绝不
// 离开根目录。
func TestDelete(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	b := New(root).Bucket("snaps")
	for _, path := range []string{"users/1_1.snap", "users/orders/1_1.snap"} {
		if err := b.Put(ctx, path, []byte("x")); err != nil {
			t.Fatal(err)
		}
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
}
