package lake

import (
	"testing"

	"github.com/tidwall/gjson"
)

// TestWriteNotify_IdempotentRetry_Redis pins the retry contract: a handle
// whose Notify succeeded but whose response was lost is retried by the
// client, possibly after other writes landed. The retry must return success
// WITHOUT appending a second delta — otherwise the retried body gets a newer
// tsSeq than the writes in between and silently overwrites them. That holds
// while the write is in the log, snapshotted or not. Once an operator has
// removed it, the handle commits again, as a new write.
func TestWriteNotify_IdempotentRetry_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))

	begin := func(body string) *WriteHandle {
		t.Helper()
		h, err := beginWrite(c, WriteRequest{
			Catalog: "acct", Path: "/x", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
		})
		if err != nil {
			t.Fatalf("NewWriteHandle: %v", err)
		}
		if err := upload(store, h, body); err != nil {
			t.Fatalf("upload: %v", err)
		}
		return h
	}

	hA := begin(`1`)
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("Notify A: %v", err)
	}
	hB := begin(`2`)
	if err := c.WriteNotify(ctx, hB); err != nil {
		t.Fatalf("Notify B: %v", err)
	}
	// The client never saw A's response and retries it after B landed.
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("retried Notify A must succeed: %v", err)
	}

	list := c.List(ctx, "acct")
	if list.Err != nil {
		t.Fatal(list.Err)
	}
	if len(list.Entries) != 2 {
		t.Fatalf("entries = %d, want 2 (the retry must not append)", len(list.Entries))
	}
	got, err := ReadString(ctx, list)
	if err != nil {
		t.Fatal(err)
	}
	if gjson.Get(got, "x").Int() != 2 {
		t.Fatalf("doc = %s, want /x=2 (B must not be overwritten by A's retry)", got)
	}

	// A read snapshots the catalog; the entries stay in the log, and a retry
	// that comes after is still the same write.
	if _, err := c.saveSnapshot(ctx, "acct", list.Entries[1].TsSeq, []byte(got)); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("retried Notify A after a snapshot: %v", err)
	}
	after := c.List(ctx, "acct")
	if after.Err != nil || after.LatestSnap == nil || len(after.Entries) != 0 {
		t.Fatalf("after the snapshot and a retry: %+v; want nothing past the snapshot", after)
	}

	// A write the operator removed is no longer in the log: its handle
	// commits it again, and it is then the newest write.
	if removed, err := c.RemoveDelta(ctx, "acct", list.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("Notify A after removal: %v", err)
	}
	again := c.List(ctx, "acct")
	if again.Err != nil || len(again.Entries) != 1 || again.Entries[0].URI != hA.URI || again.Entries[0].TsSeq.Score() <= list.Entries[1].TsSeq.Score() {
		t.Fatalf("after the removal and a retry: %+v; want A committed again, after B", again.Entries)
	}
}
