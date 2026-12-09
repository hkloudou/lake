package lake

import (
	"context"
	"fmt"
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
// are the delta entries from before the cut and the snapshot records from
// before the cut, each with the object it names. The live snapshot holds
// everything from before the cut, so no read that starts now fetches any of
// it; the live snapshot itself is never among the dead.
//
// Everything is measured on the catalog's own timeline, the timestamps of
// its tsSeqs: a delta by the tsSeq the index gave it, a snapshot by its
// stop, which is the tsSeq of the last delta it holds. No clock is read, and
// nothing is asked of object storage: the answer is in the index alone.
type Collectable struct {
	Catalog string
	Snap    *SnapInfo   // the live snapshot; nil when there is none, and then nothing is dead
	Cut     int64       // Unix second; 0 when nothing can be dead
	Deltas  []DeadDelta // oldest first
	Snaps   []SnapInfo  // superseded snapshots, oldest first
}

// DeadDelta is one committed write that the live snapshot has absorbed: an
// entry of the index, and the body object at URI.
type DeadDelta struct {
	TsSeq TimeSeqID
	URI   string
}

// Collected is what one Collect did.
type Collected struct {
	Deltas int // delta entries removed, each after its object was deleted
	Snaps  int // snapshot records removed, each after its object was deleted
	Failed int // objects that could not be deleted; the index entries naming them are kept
}

// Collectable lists what Collect would delete for the catalog, and deletes
// nothing. A window shorter than a second, zero included, means
// DefaultCollectWindow; any other window shorter than MinCollectWindow is
// raised to it. See the Collectable type for what is dead.
func (c *Client) Collectable(ctx context.Context, catalog string, window time.Duration) (*Collectable, error) {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return nil, err
	}
	window = collectWindow(window)
	first, err := c.idx.Dead(ctx, catalog, window, 0, 0, collectPage)
	if err != nil {
		return nil, err
	}
	out := &Collectable{Catalog: catalog, Snap: first.Snap, Cut: first.Cut}
	for page := first; ; {
		for _, s := range page.Snaps {
			out.Snaps = append(out.Snaps, s.SnapInfo)
		}
		if len(page.Snaps) < collectPage {
			break
		}
		if page, err = c.idx.Dead(ctx, catalog, window, index.NoPage, page.Snaps[len(page.Snaps)-1].Score, collectPage); err != nil {
			return nil, err
		}
	}
	for page := first; ; {
		for _, d := range page.Deltas {
			out.Deltas = append(out.Deltas, DeadDelta{TsSeq: d.TsSeq, URI: d.URI})
		}
		if len(page.Deltas) < collectPage {
			break
		}
		if page, err = c.idx.Dead(ctx, catalog, window, page.Deltas[len(page.Deltas)-1].Score, index.NoPage, collectPage); err != nil {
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
//   - Entries are chosen in one atomic step with the live snapshot, and
//     removed one by one by their exact content, so no live write and never
//     the live snapshot is touched, whatever happens to the catalog
//     meanwhile.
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

// dead is one index entry Collect may remove, and the object it names.
type dead struct {
	member, uri string
	score       float64
}

func deadSnaps(page index.Dead) []dead {
	out := make([]dead, len(page.Snaps))
	for i, s := range page.Snaps {
		out[i] = dead{member: s.Member, uri: s.URI, score: s.Score}
	}
	return out
}

func deadDeltas(page index.Dead) []dead {
	out := make([]dead, len(page.Deltas))
	for i, d := range page.Deltas {
		out[i] = dead{member: d.Member, uri: d.URI, score: d.Score}
	}
	return out
}

// collect is Collect with the window taken as it is.
func (c *Client) collect(ctx context.Context, catalog string, window time.Duration) (res Collected, err error) {
	first, err := c.idx.Dead(ctx, catalog, window, 0, 0, collectPage)
	if err != nil {
		return res, err
	}
	if first.Cut == 0 {
		return res, nil // no snapshot to collect behind
	}
	defer func() {
		c.emitEvent(catalog, "Collect", map[string]any{"deltas": res.Deltas, "snaps": res.Snaps, "failed": res.Failed})
	}()

	var firstFailure error
	// sweep deletes the objects of one page after another and removes from
	// the index the entries whose object is gone. after turns the score of a
	// page's last entry into where Dead resumes for this kind.
	sweep := func(kind storage.Kind, of func(index.Dead) []dead, after func(score float64) (afterDelta, afterSnap float64),
		trim func(context.Context, string, []string) (int64, error), removed *int) error {
		for page := first; ; {
			entries := of(page)
			gone := make([]string, 0, len(entries))
			for _, e := range entries {
				if err := c.deleteObject(ctx, kind, e.uri); err != nil {
					if res.Failed++; firstFailure == nil {
						firstFailure = fmt.Errorf("%s: %w", e.uri, err)
					}
					continue
				}
				gone = append(gone, e.member)
			}
			n, err := trim(ctx, catalog, gone)
			*removed += int(n)
			if err != nil {
				return fmt.Errorf("lake: collect %s: trim the index: %w", catalog, err)
			}
			if len(entries) < collectPage || ctx.Err() != nil {
				return nil
			}
			afterDelta, afterSnap := after(entries[len(entries)-1].score)
			if page, err = c.idx.Dead(ctx, catalog, window, afterDelta, afterSnap, collectPage); err != nil {
				return err
			}
		}
	}
	if err := sweep(storage.Snap, deadSnaps, func(s float64) (float64, float64) { return index.NoPage, s }, c.idx.TrimSnaps, &res.Snaps); err != nil {
		return res, err
	}
	if err := sweep(storage.Delta, deadDeltas, func(s float64) (float64, float64) { return s, index.NoPage }, c.idx.TrimDeltas, &res.Deltas); err != nil {
		return res, err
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
