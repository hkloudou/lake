package lake

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
)

// DefaultCollectWindow is the history Collectable and Collect leave in place
// before a catalog's live snapshot when no window is given: seven days.
const DefaultCollectWindow = 7 * 24 * time.Hour

// MinCollectWindow is the shortest window Collectable and Collect work with:
// a shorter one is raised to it. Whatever lies within ten minutes of the live
// snapshot's stop is never dead, so a read that listed the catalog under a
// snapshot from those ten minutes still finds everything it listed.
const MinCollectWindow = 10 * time.Minute

// collectPage is how many index entries one round reads, deletes and trims.
const collectPage = 1000

// Collectable is what a catalog no longer needs.
//
// The cut is the second of the live snapshot's stop, less the window. Dead
// are the delta entries from before the cut, with the objects they name, and
// the snapshot objects in the catalog's folder whose stop is before the cut.
// The live snapshot holds everything from before the cut, so no read that
// starts now fetches any of it; the snapshot itself is never among the dead.
//
// Everything is measured on the catalog's own timeline, the timestamps of
// its tsSeqs: a delta by the tsSeq the index gave it, a snapshot by the stop
// in its name, which is the tsSeq of the last delta it holds. No clock is
// read, so the answer depends on the catalog alone.
type Collectable struct {
	Catalog string
	Snap    *SnapInfo   // the live snapshot; nil when there is none, and then nothing is dead
	Cut     int64       // Unix second; 0 when nothing can be dead
	Deltas  []DeadDelta // oldest first
	Snaps   []DeadSnap
}

// DeadDelta is one committed write that the live snapshot has absorbed: an
// entry of the index, and the body object at URI.
type DeadDelta struct {
	TsSeq TimeSeqID
	URI   string
}

// DeadSnap is a snapshot object the catalog no longer points at.
type DeadSnap struct {
	URI  string
	Size int64 // bytes
}

// Collected is what one Collect did.
type Collected struct {
	Deltas int // index entries removed, each after its object was deleted
	Snaps  int // snapshot objects deleted
	Failed int // objects that could not be deleted; the index entries naming them are kept
}

// Collectable lists what Collect would delete for the catalog, and deletes
// nothing. A window shorter than a second, zero included, means
// DefaultCollectWindow; any other window shorter than MinCollectWindow is
// raised to it. See the Collectable type for what is dead.
//
// It needs the bucket that holds the catalog's snapshots to be a
// storage.Lister: the index names only the live snapshot, so the older ones
// are found by listing the catalog's folder.
func (c *Client) Collectable(ctx context.Context, catalog string, window time.Duration) (*Collectable, error) {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return nil, err
	}
	window = collectWindow(window)
	out, page, err := c.survey(ctx, catalog, window)
	if err != nil {
		return nil, err
	}
	for {
		for _, d := range page.Deltas {
			out.Deltas = append(out.Deltas, DeadDelta{TsSeq: d.TsSeq, URI: d.URI})
		}
		if len(page.Deltas) < collectPage {
			break
		}
		if page, err = c.idx.Dead(ctx, catalog, window, page.Deltas[len(page.Deltas)-1].Score, collectPage); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Collect deletes what Collectable lists: the only call with which Lake
// deletes anything from object storage.
//
// An object goes first and its index entry after it, and only when the
// delete succeeded. "The object does not exist" is a success — that is the
// state asked for, and what a second run after an interrupted one finds. Any
// other failure (no permission, no such bucket, a backend that cannot
// delete) leaves the entry in the index, is counted in Failed and makes
// Collect return an error after it has gone through the rest.
//
// What it guards against by itself:
//   - Entries are chosen in one atomic step with the snapshot pointer, and
//     removed one by one by their exact content, so no live write is ever
//     touched, whatever happens to the catalog meanwhile.
//   - If the live snapshot is not in storage, nothing is collected and that
//     is the error returned: the deltas are then all that is left of the
//     catalog.
//   - A read in flight keeps everything it listed as long as the snapshot it
//     listed stops inside the window, which is ten minutes at the least.
//
// What it does not guard against: a read that listed the catalog under a
// snapshot from before the cut and is still fetching. That takes a catalog
// that went unread for longer than the window while it was written, and a
// Collect in the moment between the publication of its new snapshot and the
// end of a read that began before it. That read fails with an error, never
// with part of the catalog, and the next one succeeds.
//
// What it changes: after a Collect, the live snapshot is the only copy of
// the history before the cut. It can no longer be rebuilt from the deltas.
//
// Collect runs in the caller's goroutine, one object at a time. Catalogs are
// independent: collect several at once from goroutines of your own. Run it
// from one place at a time per catalog.
func (c *Client) Collect(ctx context.Context, catalog string, window time.Duration) (res Collected, err error) {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return res, err
	}
	return c.collect(ctx, catalog, collectWindow(window))
}

// collect is Collect with the window taken as it is.
func (c *Client) collect(ctx context.Context, catalog string, window time.Duration) (res Collected, err error) {
	plan, page, err := c.survey(ctx, catalog, window)
	if err != nil {
		return res, err
	}
	if plan.Cut == 0 {
		return res, nil // no snapshot to collect behind
	}
	defer func() {
		c.emitEvent(catalog, "Collect", map[string]any{"deltas": res.Deltas, "snaps": res.Snaps, "failed": res.Failed})
	}()

	var firstFailure error
	failed := func(uri string, err error) {
		if res.Failed++; firstFailure == nil {
			firstFailure = fmt.Errorf("%s: %w", uri, err)
		}
	}
	for _, s := range plan.Snaps {
		if err := c.deleteObject(ctx, storage.Snap, s.URI); err != nil {
			failed(s.URI, err)
			continue
		}
		res.Snaps++
	}
	for len(page.Deltas) > 0 {
		gone := make([]string, 0, len(page.Deltas))
		for _, d := range page.Deltas {
			if err := c.deleteObject(ctx, storage.Delta, d.URI); err != nil {
				failed(d.URI, err)
				continue
			}
			gone = append(gone, d.Member)
		}
		n, err := c.idx.Trim(ctx, catalog, gone)
		res.Deltas += int(n)
		if err != nil {
			return res, fmt.Errorf("lake: collect %s: trim the index: %w", catalog, err)
		}
		if len(page.Deltas) < collectPage || ctx.Err() != nil {
			break
		}
		if page, err = c.idx.Dead(ctx, catalog, window, page.Deltas[len(page.Deltas)-1].Score, collectPage); err != nil {
			return res, err
		}
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	if firstFailure != nil {
		return res, fmt.Errorf("lake: collect %s: %d objects could not be deleted and stay indexed; the first: %w", catalog, res.Failed, firstFailure)
	}
	return res, nil
}

// collectWindow is the window the exported calls work with: the default for
// none, and never less than MinCollectWindow.
func collectWindow(window time.Duration) time.Duration {
	if window < time.Second {
		return DefaultCollectWindow
	}
	return max(window, MinCollectWindow)
}

// survey takes the first atomic observation of the catalog's dead entries
// and, from the folder of its snapshots, finds the dead snapshot objects and
// makes sure the live one is there.
func (c *Client) survey(ctx context.Context, catalog string, window time.Duration) (*Collectable, index.Dead, error) {
	out := &Collectable{Catalog: catalog}
	first, err := c.idx.Dead(ctx, catalog, window, 0, collectPage)
	if err != nil {
		return nil, first, err
	}
	if out.Snap, out.Cut = first.Snap, first.Cut; out.Cut == 0 {
		return out, index.Dead{}, nil
	}
	provider, bucket, livePath, err := objkey.ParseURI(first.Snap.URI)
	if err != nil {
		return nil, first, err
	}
	st, err := c.storageFor(storage.Snap, provider, bucket)
	if err != nil {
		return nil, first, err
	}
	lister, ok := st.(storage.Lister)
	if !ok {
		return nil, first, fmt.Errorf("lake: collect %s: snapshots in %s://%s: %w", catalog, provider, bucket, storage.ErrListNotSupported)
	}
	objects, err := lister.List(ctx, catalog)
	if err != nil {
		return nil, first, fmt.Errorf("lake: collect %s: list snapshots in %s://%s: %w", catalog, provider, bucket, err)
	}
	live := false
	for _, o := range objects {
		if o.Path == livePath {
			live = true
			continue
		}
		name, inFolder := strings.CutPrefix(o.Path, catalog+"/")
		if order, isSnap := objkey.SnapOrder(name); inFolder && isSnap && order[1] < uint64(first.Cut) {
			out.Snaps = append(out.Snaps, DeadSnap{URI: objkey.BuildURI(provider, bucket, o.Path), Size: o.Size})
		}
	}
	if !live {
		return nil, first, fmt.Errorf("lake: collect %s: the live snapshot %s is not in storage; nothing was collected", catalog, first.Snap.URI)
	}
	return out, first, nil
}

// deleteObject deletes the object at uri through the Resolver. A backend
// that says the object is not there has succeeded.
func (c *Client) deleteObject(ctx context.Context, kind storage.Kind, uri string) error {
	provider, bucket, path, err := objkey.ParseURI(uri)
	if err != nil {
		return err
	}
	st, err := c.storageFor(kind, provider, bucket)
	if err != nil {
		return err
	}
	d, ok := st.(storage.Deleter)
	if !ok {
		return storage.ErrDeleteNotSupported
	}
	return d.Delete(ctx, path)
}
