package mem

import (
	"context"
	"testing"
)

// TestDelete: a bucket deletes one object at a time and nothing else — not
// the object of the same path in another bucket — and deleting what is not
// there is not an error.
func TestDelete(t *testing.T) {
	ctx, s := context.Background(), New()
	b, other := s.Bucket("snaps"), s.Bucket("other")
	for _, path := range []string{"users/1_1.snap", "users/2_1.snap"} {
		if err := b.Put(ctx, path, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	_ = other.Put(ctx, "users/1_1.snap", []byte("another bucket"))

	if err := b.Delete(ctx, "users/1_1.snap"); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, "users/1_1.snap"); err != nil {
		t.Fatalf("deleting a missing object: %v", err)
	}
	if _, err := b.Get(ctx, "users/1_1.snap"); err == nil {
		t.Fatal("the deleted object can still be read")
	}
	if _, err := b.Get(ctx, "users/2_1.snap"); err != nil {
		t.Fatalf("another object of the bucket is gone: %v", err)
	}
	if _, err := other.Get(ctx, "users/1_1.snap"); err != nil {
		t.Fatalf("the object of the same path in another bucket is gone: %v", err)
	}
}

// TestMetadata: an object put with metadata gives it back with its body, a
// plain Put has none, and neither the stored nor the returned map is the
// caller's.
func TestMetadata(t *testing.T) {
	ctx, b := context.Background(), New().Bucket("data")
	meta := map[string]string{"path": "/profile", "merge-type": "2"}
	if err := b.PutWithMeta(ctx, "users/a.dat", []byte(`{"a":1}`), meta); err != nil {
		t.Fatal(err)
	}
	meta["path"] = "/changed-after-the-put"

	data, got, err := b.GetWithMeta(ctx, "users/a.dat")
	if err != nil || string(data) != `{"a":1}` || len(got) != 2 || got["path"] != "/profile" || got["merge-type"] != "2" {
		t.Fatalf("GetWithMeta = %q, %v, %v", data, got, err)
	}
	got["path"] = "/changed-after-the-get"
	if _, again, _ := b.GetWithMeta(ctx, "users/a.dat"); again["path"] != "/profile" {
		t.Fatalf("the stored metadata changed to %q", again["path"])
	}

	if err := b.Put(ctx, "users/1_1.snap", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, none, err := b.GetWithMeta(ctx, "users/1_1.snap"); err != nil || len(none) != 0 {
		t.Fatalf("a plain Put has metadata %v, %v", none, err)
	}
}
