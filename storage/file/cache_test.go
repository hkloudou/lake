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

// age makes a cache file look as if it had been written d ago.
func age(t *testing.T, name string, d time.Duration) {
	t.Helper()
	old := time.Now().Add(-d)
	if err := os.Chtimes(name, old, old); err != nil {
		t.Fatal(err)
	}
}

// files lists the names in a cache directory, sorted.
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

// TestCache_ReadThroughThenHit: a miss runs the loader once and stores the
// bytes at root/namespace/key; after that the loader is not needed.
func TestCache_ReadThroughThenHit(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 2)
	loads := 0
	load := func() ([]byte, error) { loads++; return []byte(`{"a":1}`), nil }

	if got, err := c.Take(ctx, "oss/snaps", "users/1_1.snap", load); err != nil || string(got) != `{"a":1}` {
		t.Fatalf("first Take = %q, %v", got, err)
	}
	// The content as it is, then four bytes: the CRC-32C of the entry's
	// name, a zero byte and the content (0x24144a81, computed apart from
	// this code).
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

// TestCache_AnOldEntryIsStillServed: a snapshot does not go stale with age.
// One cached long ago is the catalog's current snapshot until a newer one is
// saved, so it is served without asking the bucket.
func TestCache_AnOldEntryIsStillServed(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 2)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("current")); err != nil {
		t.Fatal(err)
	}
	age(t, filepath.Join(root, "ns", "users", "1_1.snap"), 1000*time.Hour)
	got, err := c.Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return nil, errors.New("unexpected load") })
	if err != nil || string(got) != "current" {
		t.Fatalf("Take = %q, %v; want the cached snapshot", got, err)
	}
}

// TestCache_KeepsTheNewestStopSeconds: a directory keeps the snapshots of
// its keep newest stop seconds — every snapshot of those seconds, however
// many — and drops the ones of earlier seconds. The second is read from the
// file name, not from when the file was written, and a later removal
// generation outranks any second of an earlier one. Whatever is not a
// snapshot of that directory stays where it is.
func TestCache_KeepsTheNewestStopSeconds(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 2)
	dir := filepath.Join(root, "ns", "users")
	set := func(key string) {
		t.Helper()
		if err := c.Set(ctx, "ns", key, []byte("x")); err != nil {
			t.Fatalf("Set %s: %v", key, err)
		}
	}

	// Three snapshots within one second and one in the next: two seconds, all
	// four files stay.
	for _, key := range []string{"users/1700000000_12.snap", "users/1700000000_5.snap", "users/1700000001_1.snap", "users/1700000000_7.snap"} {
		set(key)
	}
	want := []string{"1700000000_12.snap", "1700000000_5.snap", "1700000000_7.snap", "1700000001_1.snap"}
	if got := files(t, dir); !slices.Equal(got, want) {
		t.Fatalf("two seconds of snapshots: %v, want all of %v", got, want)
	}

	// A third second arrives: the whole oldest second goes.
	set("users/1700000002_1.snap")
	if got, want := files(t, dir), []string{"1700000001_1.snap", "1700000002_1.snap"}; !slices.Equal(got, want) {
		t.Fatalf("after a third second: %v, want %v", got, want)
	}

	// Not snapshots of this directory: a delta, and a catalog below.
	set("users/0123456789abcdef0123456789abcdef.dat")
	set("users/orders/1_1.snap")
	// A snapshot of a later removal generation outranks both seconds, whatever its stop.
	set("users/1700000000_3-g1.snap")
	want = []string{"0123456789abcdef0123456789abcdef.dat", "1700000000_3-g1.snap", "1700000002_1.snap", "orders"}
	if got := files(t, dir); !slices.Equal(got, want) {
		t.Fatalf("after the generation-1 snapshot: %v, want %v", got, want)
	}
	if got := files(t, filepath.Join(dir, "orders")); !slices.Equal(got, []string{"1_1.snap"}) {
		t.Fatalf("the catalog below was touched: %v", got)
	}
}

// TestCache_ASnapshotOfAnEarlierSecondIsNotStored: a reader that still holds
// a pointer from an earlier second gets its snapshot from the bucket, and
// the cache does not take it in: it must not push a newer second out. An
// older snapshot of a second that is kept is stored like any other.
func TestCache_ASnapshotOfAnEarlierSecondIsNotStored(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 1)
	if err := c.Set(ctx, "ns", "users/5_2.snap", []byte("newest")); err != nil {
		t.Fatal(err)
	}
	loads := 0
	for range 2 {
		got, err := c.Take(ctx, "ns", "users/3_1.snap", func() ([]byte, error) { loads++; return []byte("older"), nil })
		if err != nil || string(got) != "older" {
			t.Fatalf("Take of the earlier second = %q, %v", got, err)
		}
	}
	if loads != 2 {
		t.Errorf("the snapshot of the earlier second was loaded %d times, want 2: it is not kept", loads)
	}
	if err := c.Set(ctx, "ns", "users/5_1.snap", []byte("same second")); err != nil {
		t.Fatal(err)
	}
	if got, want := files(t, filepath.Join(root, "ns", "users")), []string{"5_1.snap", "5_2.snap"}; !slices.Equal(got, want) {
		t.Fatalf("directory = %v, want the two snapshots of the kept second %v", got, want)
	}
}

// TestCache_KeepBelowOneKeepsAll: with keep < 1 nothing is ever trimmed.
func TestCache_KeepBelowOneKeepsAll(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 0)
	for _, key := range []string{"users/1_1.snap", "users/2_1.snap", "users/3_1.snap"} {
		if err := c.Set(ctx, "ns", key, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	if got := files(t, filepath.Join(root, "ns", "users")); len(got) != 3 {
		t.Fatalf("directory = %v, want all three", got)
	}
}

// TestCache_TrimsEvenWhenTheWriteFails: the trimming comes before the write,
// so a directory that cannot take the new entry — a full disk — still loses
// its surplus snapshots, which is what makes room again.
func TestCache_TrimsEvenWhenTheWriteFails(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 1)
	if err := c.Set(ctx, "ns", "users/1_1.snap", []byte("x")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "ns", "users")
	// A directory sits where the new entry's file should go: the write fails.
	if err := os.Mkdir(filepath.Join(dir, "2_1.snap"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, "ns", "users/2_1.snap", []byte("x")); err == nil {
		t.Fatal("the write was expected to fail")
	}
	if _, err := os.Stat(filepath.Join(dir, "1_1.snap")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the surplus snapshot survived a failed write: %v", err)
	}
}

// TestCache_Sweep: a sweep reaches every directory, the ones nothing is
// written to any more included. It deletes what was written longer ago than
// the given age, keeps the rest, and reports what it removed and how many
// bytes remain.
func TestCache_Sweep(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 2)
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

// TestCache_SweepEdges: without an age a sweep only measures; a cache that
// was never written to is empty, not an error; a cancelled context stops it.
func TestCache_SweepEdges(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()

	c := NewCache(root, 2)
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

	never := NewCache(filepath.Join(root, "never-created"), 2)
	if removed, remaining, err := never.Sweep(ctx, time.Hour); err != nil || removed != 0 || remaining != 0 {
		t.Fatalf("Sweep of a missing root = %d, %d, %v; want an empty result", removed, remaining, err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := c.Sweep(cancelled, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sweep with a cancelled context = %v, want context.Canceled", err)
	}
}

// TestCache_LoaderErrorIsNotStored: a failed load is returned and leaves no
// entry behind.
func TestCache_LoaderErrorIsNotStored(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	sentinel := errors.New("bucket unavailable")
	if _, err := NewCache(root, 2).Take(ctx, "ns", "users/1_1.snap", func() ([]byte, error) { return nil, sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want the loader's error", err)
	}
	if _, err := os.Stat(filepath.Join(root, "ns", "users", "1_1.snap")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a failed load left an entry in the cache: %v", err)
	}
}

// TestCache_ConcurrentMissSharesTheLoad: callers that miss the same entry
// while it is being loaded wait for that load instead of starting their own.
func TestCache_ConcurrentMissSharesTheLoad(t *testing.T) {
	ctx := context.Background()
	c := NewCache(t.TempDir(), 2)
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
	c := NewCache(root, 2)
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

// TestCache_DeletesBesideReadersAreOnlyMisses: files vanish under the
// readers' feet — newer snapshots keep arriving and push the older ones out,
// and a sweep running in a loop deletes whatever it finds — yet every Take
// returns the whole, right bytes and no error. A deleted file is a miss,
// never a conflict.
func TestCache_DeletesBesideReadersAreOnlyMisses(t *testing.T) {
	ctx := context.Background()
	c := NewCache(t.TempDir(), 2)
	keys := []string{"a/1_1.snap", "a/2_1.snap", "a/3_1.snap", "a/4_1.snap", "b/1_1.snap", "b/c/1_1.snap"}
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

// TestCache_AFileThatDoesNotCheckOutIsAMiss: a cache must never answer with
// the wrong bytes. A file cut short, damaged, emptied or written in another
// format is treated like a missing one: the loader answers, and the file is
// whole again afterwards.
func TestCache_AFileThatDoesNotCheckOutIsAMiss(t *testing.T) {
	const body = `{"name":"Alice","orders":[1,2,3]}`
	for name, damage := range map[string]func([]byte) []byte{
		"cut short":         func(b []byte) []byte { return b[:len(b)-3] },
		"cut at a boundary": func(b []byte) []byte { return b[:len(b)-4] }, // the content without its checksum
		"one byte changed":  func(b []byte) []byte { b[len(b)-9] ^= 0x01; return b },
		"empty":             func([]byte) []byte { return nil },
		"checksum only":     func(b []byte) []byte { return b[len(b)-4:] },
		"a byte appended":   func(b []byte) []byte { return append(b, '}') },
		"zeros appended":    func(b []byte) []byte { return append(b, 0, 0, 0, 0) },
		"checksum replaced": func(b []byte) []byte { copy(b[len(b)-4:], []byte{0, 0, 0, 0}); return b },
		// What a crash can leave when the size was recorded but not the data:
		// the right length, with zeros where the end should be.
		"end zero-filled": func(b []byte) []byte { clear(b[len(b)-12:]); return b },
		"another layout":  func(b []byte) []byte { return append([]byte{0, 0, 0, 33, 1, 2, 3, 4}, b[:len(b)-4]...) },
	} {
		t.Run(name, func(t *testing.T) {
			root, ctx := t.TempDir(), context.Background()
			c := NewCache(root, 2)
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

// TestCache_NamesThatDifferOnlyInCaseNeverShareContent: catalog names are
// case-sensitive. On a filesystem that is not, "Users" and "users" are one
// directory and their snapshots one file — and still neither catalog is
// ever given the other's snapshot, because a file names the entry it holds.
// On a case-sensitive filesystem the two simply have files of their own;
// the test holds on both.
func TestCache_NamesThatDifferOnlyInCaseNeverShareContent(t *testing.T) {
	root, ctx := t.TempDir(), context.Background()
	c := NewCache(root, 2)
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
