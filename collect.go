package lake

import (
	"context"
	"fmt"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
)

// Keep says what Collectable and Collect leave in place. The zero value is
// the default: the two newest snapshots, and the last seven days.
type Keep struct {
	// Snaps is how many of the catalog's newest snapshots stay, whatever
	// their age, together with every delta after the oldest of them. It
	// counts stops: two snapshots that stop at the same write, saved by two
	// processes to two places, are one snapshot twice and count once, and
	// both stay. Below 1 means DefaultKeepSnaps.
	Snaps int
	// Window is how far back from now nothing is collected, now being the
	// clock of Redis: a minute, an hour, a month, counted in whole seconds
	// and rounded up. The newest snapshot from
	// before the window stays too: it is where the cut is made, and what the
	// window can be replayed from. Below one second means DefaultKeepWindow,
	// which covers the zero value and a bare number (Window: 60 is sixty
	// nanoseconds, not sixty seconds).
	//
	// The window is also how long a write's handle may still be notified
	// again: a retry that arrives after its entry was collected is committed
	// as a new write whose object is gone. Keep it longer than any client
	// retries.
	Window time.Duration
}

const (
	DefaultKeepSnaps  = 2
	DefaultKeepWindow = 7 * 24 * time.Hour
)

// rule is k with the defaults filled in.
func (k Keep) rule() (snaps int, window time.Duration) {
	if snaps = k.Snaps; snaps < 1 {
		snaps = DefaultKeepSnaps
	}
	if window = k.Window; window < time.Second {
		window = DefaultKeepWindow
	}
	return snaps, window
}

// collectPage is how many index entries one round reads, deletes and trims.
const collectPage = 1000

// Collectable is what a catalog no longer needs.
//
// Every snapshot is a line that is safe to cut at: it holds every write up
// to its stop, so nothing before it is needed to read the catalog. Line is
// the last one that leaves enough behind it. It is the stop of the newest
// snapshot that is both
//
//   - the Keep.Snaps-th newest or an older one, so that many snapshots stay,
//     whatever their age — counted by stop, so that a snapshot saved twice
//     is one; and
//   - from before Keep.Window: it stops more than the window back from now.
//
// Dead are the delta entries and the snapshot records before the line, by
// tsSeq, each with the object it names. The line's snapshot stays, with
// every delta after it. So no write is ever lost, every kept snapshot can
// still be brought up to date, and everything from inside the window can be
// replayed from a snapshot that is older than the window.
//
// A catalog with fewer snapshots than Keep.Snaps has nothing dead, and
// neither has one without a snapshot from before the window: old deltas
// stay until a snapshot that holds them has aged past it.
//
// Times are the timestamps of tsSeqs — a delta's own, a snapshot's stop —
// and now is the clock of Redis, which issues them. Nothing is asked of
// object storage: the answer is in the index alone.
//
// The lists are read a page at a time, and each page under the line of its
// own moment. Line is that of the first. On a catalog that is written and
// snapshotted meanwhile the line moves forward, and a later page can list
// entries past Line. Each of them was dead when it was listed; a Collect
// decides anew for every page it deletes.
type Collectable struct {
	Catalog string
	Snap    *SnapInfo   // the live snapshot; nil when there is none, and then nothing is dead
	Line    TimeSeqID   // the stop of the snapshot cut at; zero when nothing can be dead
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
// nothing. See the Collectable type for what is dead.
func (c *Client) Collectable(ctx context.Context, catalog string, keep Keep) (*Collectable, error) {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return nil, err
	}
	snaps, window := keep.rule()
	out := &Collectable{Catalog: catalog}
	err := eachDeadPage(ctx, catalog, snaps, window, c.idx.DeadSnaps, func(page index.Dead) error {
		if out.Snap == nil {
			out.Snap, out.Line = page.Snap, page.Line
		}
		for _, e := range page.Entries {
			out.Snaps = append(out.Snaps, SnapInfo{StopTsSeq: e.TsSeq, URI: e.URI})
		}
		return nil
	})
	if err != nil || out.Line == (TimeSeqID{}) {
		return out, err
	}
	err = eachDeadPage(ctx, catalog, snaps, window, c.idx.DeadDeltas, func(page index.Dead) error {
		for _, e := range page.Entries {
			out.Deltas = append(out.Deltas, DeadDelta{TsSeq: e.TsSeq, URI: e.URI})
		}
		return nil
	})
	return out, err
}

// deadPager is index.DeadSnaps or index.DeadDeltas.
type deadPager func(ctx context.Context, catalog string, keep int, window time.Duration, after float64, limit int) (index.Dead, error)

// eachDeadPage hands fn one page after another of what next finds dead,
// until a page comes back short. Every page is an observation of its own:
// the line it was read under is the one of that moment.
//
// Known and accepted, not a bug: the next page starts after the last score
// of this one, and two snapshot records can share a score (one stop, saved
// by two processes to two places). When a page ends between the two, this
// run does not reach the second. Nothing that should stay is deleted; the
// record is only left dead a while longer, and the next Collect, which
// starts from the lowest score, deletes it. Delta scores are unique, so
// deltas are never left this way. Closing the gap would take a cursor of
// score and member, or a page that grows past its size, for a case that
// needs such a pair to straddle exactly the collectPage-th entry; it was
// weighed and declined.
func eachDeadPage(ctx context.Context, catalog string, keep int, window time.Duration, next deadPager, fn func(index.Dead) error) error {
	for after := 0.0; ; {
		page, err := next(ctx, catalog, keep, window, after, collectPage)
		if err != nil {
			return err
		}
		if err := fn(page); err != nil {
			return err
		}
		if len(page.Entries) < collectPage {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		after = page.Entries[len(page.Entries)-1].Score
	}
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
//   - Entries are chosen in one atomic step with the snapshots to keep, and
//     removed one by one by their exact content, so no live write and none
//     of the kept snapshots is touched, whatever happens to the catalog
//     meanwhile.
//   - A read in flight keeps everything it listed if the snapshot it listed
//     is the one cut at or a later one: any of the newest kept, any from
//     inside the window, and the last one from before it. With two
//     snapshots kept, a read that listed the catalog just before its
//     current snapshot was published is covered: it listed the one before.
//
// What it does not guard against: a read still fetching under a snapshot
// older than that. With one snapshot kept, that is a read of a catalog
// whose last write is older than the window, overtaken by one new snapshot
// and a Collect — with a window of minutes, an ordinary pair of overlapping
// reads; with two kept, it takes two new snapshots and a Collect. That read
// fails with an error, never with part of the catalog, and the next one
// succeeds. A short window wants at least two snapshots kept.
//
// What it changes: the history from before the line exists only in the
// snapshot cut at from then on. It can no longer be rebuilt from the
// deltas.
//
// Collect runs in the caller's goroutine, one object at a time. Catalogs are
// independent: collect several at once from goroutines of your own. Run it
// from one place at a time per catalog.
func (c *Client) Collect(ctx context.Context, catalog string, k Keep) (res Collected, err error) {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return res, err
	}
	keep, window := k.rule()
	var (
		cut          bool // there was a line to cut at
		firstFailure error
	)
	defer func() {
		if cut {
			c.emitEvent(catalog, "Collect", map[string]any{"deltas": res.Deltas, "snaps": res.Snaps, "failed": res.Failed})
		}
	}()
	// sweep goes through one kind page by page: it deletes each object and
	// then removes from the index the entries whose object is gone.
	sweep := func(kind storage.Kind, next deadPager, trim func(context.Context, string, []string) (int64, error), removed *int) error {
		return eachDeadPage(ctx, catalog, keep, window, next, func(page index.Dead) error {
			cut = cut || page.Line != (TimeSeqID{})
			gone := make([]string, 0, len(page.Entries))
			for _, e := range page.Entries {
				if ctx.Err() != nil {
					// Told to stop: what is left is not tried, and so not counted
					// as failed. (Known and accepted: the one delete the stop cut
					// short was tried and did not succeed, and is counted.)
					break
				}
				if err := c.deleteObject(ctx, kind, e.URI); err != nil {
					if res.Failed++; firstFailure == nil {
						firstFailure = fmt.Errorf("%s: %w", e.URI, err)
					}
					continue
				}
				gone = append(gone, e.URI)
			}
			// Known and accepted: when ctx has ended, this trim fails with it
			// and the objects just deleted stay indexed. It is not run under
			// a context of its own: told to stop, Collect stops. Nothing
			// reads those entries — they are below the line — and to the
			// next run their objects are gone already, which is a delete
			// that succeeded, so it trims them.
			n, err := trim(ctx, catalog, gone)
			*removed += int(n)
			if err != nil {
				return fmt.Errorf("lake: collect %s: trim the index: %w", catalog, err)
			}
			return nil
		})
	}
	if err := sweep(storage.Snap, c.idx.DeadSnaps, c.idx.TrimSnaps, &res.Snaps); err != nil || !cut {
		return res, err // failed, or no snapshot to cut at
	}
	if err := sweep(storage.Delta, c.idx.DeadDeltas, c.idx.TrimDeltas, &res.Deltas); err != nil {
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

// deleteObject deletes the object at uri through the Resolver. A backend
// that says the object is not there has succeeded.
func (c *Client) deleteObject(ctx context.Context, kind storage.Kind, uri string) error {
	st, path, err := c.locate(kind, uri)
	if err != nil {
		return err
	}
	d, ok := st.(storage.Deleter)
	if !ok {
		return storage.ErrDeleteNotSupported
	}
	return d.Delete(ctx, path)
}
