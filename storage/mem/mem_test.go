package mem

import (
	"context"
	"testing"

	"github.com/hkloudou/lake/v3/storage"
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

	d := b.(storage.Deleter)
	if err := d.Delete(ctx, "users/1_1.snap"); err != nil {
		t.Fatal(err)
	}
	if err := d.Delete(ctx, "users/1_1.snap"); err != nil {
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
