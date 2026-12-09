package file

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// age makes a cache file look as if it had been written d ago.
func age(t *testing.T, name string, d time.Duration) {
	t.Helper()
	old := time.Now().Add(-d)
	if err := os.Chtimes(name, old, old); err != nil {
		t.Fatal(err)
	}
}

// TestCache_ReadThroughThenHit: a miss runs the loader once and stores the
// bytes at root/namespace/key; after that the loader is not needed.
func TestCache_ReadThroughThenHit(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	loads := 0
	load := func() ([]byte, error) { loads++; return []byte(`{"a":1}`), nil }

	if got, err := c.Take(ctx, "oss/snaps", "users/1_1.snap", load); err != nil || string(got) != `{"a":1}` {
		t.Fatalf("first Take = %q, %v", got, err)
	}
	onDisk := filepath.Join(root, "oss", "snaps", "users", "1_1.snap")
	if data, err := os.ReadFile(onDisk); err != nil || string(data) != `{"a":1}` {
		t.Fatalf("cache file = %q, %v", data, err)
	}
	got, err := c.Take(ctx, "oss/snaps", "users/1_1.snap", func() ([]byte, error) {
		return nil, errors.New("a hit must not run the loader")
	})
	if err != nil || string(got) != `{"a":1}` || loads != 1 {
		t.Fatalf("second Take = %q, %v after %d loads; want the stored bytes and one load", got, err, loads)
	}
}

// TestCache_ExpiredEntryIsReloaded: an entry older than ttl is not served;
// the loader runs again and the file is fresh afterwards.
func TestCache_ExpiredEntryIsReloaded(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("old")); err != nil {
		t.Fatal(err)
	}
	onDisk := filepath.Join(root, "ns", "users", "1_1.snap")
	age(t, onDisk, 2*time.Hour)

	got, err := c.Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return []byte("new"), nil })
	if err != nil || string(got) != "new" {
		t.Fatalf("Take of an expired entry = %q, %v; want the reloaded bytes", got, err)
	}
	if data, _ := os.ReadFile(onDisk); string(data) != "new" {
		t.Fatalf("cache file after the reload = %q", data)
	}
	if got, err := c.Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return nil, errors.New("unexpected load") }); err != nil || string(got) != "new" {
		t.Fatalf("Take after the reload = %q, %v", got, err)
	}
}

// TestCache_WriteDropsExpiredNeighbours: storing an entry deletes the expired
// files of its own directory — the older snapshots of the same catalog — and
// nothing else: not the files still within ttl, not the directory of a
// catalog below it.
func TestCache_WriteDropsExpiredNeighbours(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	for _, key := range []string{"users/1_1.snap", "users/2_1.snap", "users/orders/1_1.snap"} {
		if err := c.Set(ctx, "ns", key, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(root, "ns", "users")
	age(t, filepath.Join(dir, "1_1.snap"), 2*time.Hour)
	age(t, filepath.Join(dir, "orders", "1_1.snap"), 2*time.Hour)

	if err := c.Set(ctx, "ns", "users/3_1.snap", []byte("x")); err != nil {
		t.Fatal(err)
	}
	exists := func(parts ...string) bool {
		_, err := os.Stat(filepath.Join(append([]string{dir}, parts...)...))
		return err == nil
	}
	if exists("1_1.snap") {
		t.Error("the expired snapshot next to the new one was kept")
	}
	if !exists("2_1.snap") || !exists("3_1.snap") {
		t.Error("an entry within ttl was deleted")
	}
	if !exists("orders", "1_1.snap") {
		t.Error("a file of another directory was deleted")
	}
}

// TestCache_NoTTLKeepsEverything: with ttl <= 0 an old entry is served and
// nothing is ever deleted.
func TestCache_NoTTLKeepsEverything(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 0)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("old")); err != nil {
		t.Fatal(err)
	}
	onDisk := filepath.Join(root, "ns", "users", "1_1.snap")
	age(t, onDisk, 1000*time.Hour)
	if err := c.Set(ctx, "ns", "users/2_1.snap", []byte("new")); err != nil {
		t.Fatal(err)
	}
	got, err := c.Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return nil, errors.New("unexpected load") })
	if err != nil || string(got) != "old" {
		t.Fatalf("Take = %q, %v; want the old entry", got, err)
	}
}

// TestCache_LoaderErrorIsNotStored: a failed load is returned and leaves no
// entry behind.
func TestCache_LoaderErrorIsNotStored(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	sentinel := errors.New("bucket unavailable")
	if _, err := NewCache(root, time.Hour).Take(ctx, "ns", "k", func() ([]byte, error) { return nil, sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want the loader's error", err)
	}
	if _, err := os.Stat(filepath.Join(root, "ns", "k")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a failed load left an entry in the cache: %v", err)
	}
}

// TestCache_ConcurrentMissSharesTheLoad: callers that miss the same entry
// while it is being loaded wait for that load instead of starting their own.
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
			if got, err := c.Take(ctx, "ns", "k", load); err != nil || string(got) != "v" {
				t.Errorf("Take = %q, %v", got, err)
			}
		})
	}
	<-entered
	time.Sleep(20 * time.Millisecond) // let the others reach the wait
	close(release)
	wg.Wait()
	// A caller scheduled only after the load had finished finds the file. One
	// that missed and then started after the flight ended loads again; eight
	// loads would mean nothing was shared.
	if n := loads.Load(); n > 2 {
		t.Fatalf("loader ran %d times for one entry", n)
	}
}

// TestCache_RefusesPathsOutsideTheRoot: neither part of an entry's name may
// leave the cache directory.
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

// TestCache_WriteCleansEvenWhenItFails: the cleaning comes before the write,
// so a directory that cannot take the new entry — a full disk — still loses
// its expired files, which is what makes room again.
func TestCache_WriteCleansEvenWhenItFails(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, time.Hour)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("x")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "ns", "users")
	age(t, filepath.Join(dir, "1_1.snap"), 2*time.Hour)
	// A directory sits where the new entry's file should go: the write fails.
	if err := os.Mkdir(filepath.Join(dir, "2_1.snap"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := c.Set(ctx, "ns", "users/2_1.snap", []byte("x")); err == nil {
		t.Fatal("the write was expected to fail")
	}
	if _, err := os.Stat(filepath.Join(dir, "1_1.snap")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the expired entry survived a failed write: %v", err)
	}
}

// TestCache_Sweep: a sweep reaches every directory, the ones nothing is
// written to any more included. It deletes the expired files, keeps the
// rest, and reports what it removed and how many bytes remain.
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

	removed, remaining, err := c.Sweep(ctx)
	if err != nil || removed != 3 || remaining != int64(len("kept-12345")+len("kept-1")) {
		t.Fatalf("Sweep = %d removed, %d bytes remaining, %v; want 3 removed and 16 bytes", removed, remaining, err)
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

// TestCache_SweepEdges: without a ttl a sweep only measures; a cache that
// was never written to is empty, not an error; a cancelled context stops it.
func TestCache_SweepEdges(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()

	forever := NewCache(root, 0)
	if err := forever.Set(ctx, "ns", "users/1_1.snap", []byte("12345")); err != nil {
		t.Fatal(err)
	}
	age(t, filepath.Join(root, "ns", "users", "1_1.snap"), 1000*time.Hour)
	if removed, remaining, err := forever.Sweep(ctx); err != nil || removed != 0 || remaining != 5 {
		t.Fatalf("Sweep without a ttl = %d removed, %d bytes, %v; want 0 removed, 5 bytes", removed, remaining, err)
	}

	never := NewCache(filepath.Join(root, "never-created"), time.Hour)
	if removed, remaining, err := never.Sweep(ctx); err != nil || removed != 0 || remaining != 0 {
		t.Fatalf("Sweep of a missing root = %d, %d, %v; want an empty result", removed, remaining, err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := NewCache(root, time.Hour).Sweep(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sweep with a cancelled context = %v, want context.Canceled", err)
	}
}

// TestCache_DeletesBesideReadersAreOnlyMisses: files vanish under the
// readers' feet — entries expire almost at once, and both the writes and a
// sweep running in a loop delete them — yet every Take returns the whole,
// right bytes and no error. A deleted file is a miss, never a conflict.
func TestCache_DeletesBesideReadersAreOnlyMisses(t *testing.T) {
	ctx := context.Background()
	c := NewCache(t.TempDir(), time.Millisecond)
	keys := []string{"a/1_1.snap", "a/2_1.snap", "b/1_1.snap", "b/c/1_1.snap"}
	body := func(key string) []byte { return bytes.Repeat([]byte(key+"|"), 4096) } // ~50 KB each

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
			n, _, err := c.Sweep(ctx)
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
