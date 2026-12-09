package mem

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
)

// TestDeleteAndList: a bucket lists the objects directly inside a folder —
// not those of the folders below it, not those of another bucket — with
// their size and the time they were stored, and deletes one object at a
// time; deleting what is not there is not an error.
func TestDeleteAndList(t *testing.T) {
	ctx, s := context.Background(), New()
	b := s.Bucket("snaps")
	start := time.Now()
	for path, body := range map[string]string{
		"users/1_1.snap":        "12345",
		"users/2_1.snap":        "1",
		"users/orders/1_1.snap": "below",
		"usersx/1_1.snap":       "sibling",
	} {
		if err := b.Put(ctx, path, []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Bucket("other").Put(ctx, "users/9_9.snap", []byte("another bucket"))

	paths := func() []string {
		t.Helper()
		objs, err := b.(storage.Lister).List(ctx, "users")
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, o := range objs {
			if o.ModTime.Before(start) || o.ModTime.After(time.Now()) {
				t.Errorf("%s: ModTime %v is not the time it was stored", o.Path, o.ModTime)
			}
			if o.Path == "users/1_1.snap" && o.Size != 5 {
				t.Errorf("%s: Size = %d, want 5", o.Path, o.Size)
			}
			out = append(out, o.Path)
		}
		slices.Sort(out)
		return out
	}
	if got, want := paths(), []string{"users/1_1.snap", "users/2_1.snap"}; !slices.Equal(got, want) {
		t.Fatalf("List = %v, want %v", got, want)
	}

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
	if got, want := paths(), []string{"users/2_1.snap"}; !slices.Equal(got, want) {
		t.Fatalf("List after the delete = %v, want %v", got, want)
	}
	if objs, err := b.(storage.Lister).List(ctx, "nobody"); err != nil || len(objs) != 0 {
		t.Fatalf("List of a folder that does not exist = %v, %v", objs, err)
	}
}
