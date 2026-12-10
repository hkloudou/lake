package lake

import (
	"context"
	"fmt"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
)

// snapSaveTimeout bounds an async save so a stalled backend cannot pin the
// goroutine, its document buffer and the catalog's save slot forever.
const snapSaveTimeout = 5 * time.Minute

// IterateSnaps streams every catalog's live snapshot to fn and stops when fn
// returns false. Each snap.URI is a complete object locator, so backup
// tooling can copy snapshots straight to an archive. It finds the catalogs
// by scanning the Redis keyspace, so it costs in proportion to every key of
// the database, and a catalog can be yielded twice.
func (c *Client) IterateSnaps(ctx context.Context, fn func(catalog string, snap SnapInfo) bool) error {
	return c.idx.IterateSnaps(ctx, fn)
}

// saveSnapshotAsync is saveSnapshot for the read path's detached goroutine:
// bounded by snapSaveTimeout, and a panic in a storage backend or event
// handler is reported instead of killing the process (there is no caller
// stack to recover on).
func (c *Client) saveSnapshotAsync(catalog, shard string, stop index.TimeSeqID, data []byte) {
	defer func() {
		if r := recover(); r != nil {
			defer func() { _ = recover() }() // a handler that panics on this event too
			c.emitEvent(catalog, "SnapshotError", map[string]any{"stop": stop.String(), "err": fmt.Sprintf("panic: %v", r)})
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), snapSaveTimeout)
	defer cancel()
	_, _ = c.saveSnapshot(ctx, catalog, shard, stop, data)
}

// saveSnapshot uploads the snap object and records it in the index — only
// while the write it stops at is still in the catalog's log (AddSnap drops
// the record if the catalog was deleted, or that write removed, since the
// read that produced data). The recorded snapshot with the latest stop is
// the live one, so a save that lands late does not replace a newer snapshot.
// A failure is user-invisible by design (the next read regenerates); a
// "SnapshotError" event reports it.
//
// shard is the shard prefix of the write the snapshot stops at, "" for none:
// the snapshot is stored under the same prefix, so a catalog whose writes
// are spread has its snapshots spread with them.
func (c *Client) saveSnapshot(ctx context.Context, catalog, shard string, stop index.TimeSeqID, data []byte) (uri string, err error) {
	defer func() {
		if err != nil {
			c.emitEvent(catalog, "SnapshotError", map[string]any{"stop": stop.String(), "err": err.Error()})
		}
	}()
	path := shard + objkey.SnapPath(catalog, stop.String())
	st, err := c.storageFor(storage.Snap, c.snapProvider, c.snapBucket)
	if err != nil {
		return "", fmt.Errorf("resolve snap target: %w", err)
	}
	if err := st.Put(ctx, path, data); err != nil {
		return "", fmt.Errorf("save snapshot: %w", err)
	}
	uri = objkey.BuildURI(c.snapProvider, c.snapBucket, path)
	if err := c.idx.AddSnap(ctx, catalog, stop, uri); err != nil {
		return "", fmt.Errorf("index snapshot: %w", err)
	}
	return uri, nil
}
