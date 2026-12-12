package lake

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/merge"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
)

// readData loads the snapshot and the delta bodies in parallel, merges them,
// and — with a snap target configured and enough new deltas — persists a new
// snapshot asynchronously.
func (c *Client) readData(ctx context.Context, list *ListResult) ([]byte, error) {
	c.emitEvent(list.catalog, "Read", nil)
	if list.Err != nil {
		return nil, list.Err
	}

	// The snapshot and the deltas are fetched at once, and the first fetch
	// to fail ends the read: fail keeps its error and cancels the others. A
	// delta that cannot be used is then reported as that, and at once, also
	// while the snapshot is slow to come.
	//
	// The error is kept here and not given to the context as its cause. A
	// fetch may be shared with another read of the catalog (a cache's single
	// flight), and what cancels it comes out of it as its error: with a
	// cause, the other read would be handed this read's failure. Cancelled
	// plainly, the other read sees that this one gave up and fetches itself.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		base  = []byte("{}")
		wg    sync.WaitGroup
		once  sync.Once
		first error
	)
	fail := func(err error) { once.Do(func() { first = err; cancel() }) }
	if list.LatestSnap != nil {
		wg.Go(func() {
			var err error
			if base, err = c.fetchSnap(ctx, list.LatestSnap.URI); err != nil {
				fail(fmt.Errorf("load snapshot: %w", err))
			}
		})
	}
	c.fillBodies(ctx, list.Entries, func(err error) { fail(fmt.Errorf("load deltas: %w", err)) })
	wg.Wait()
	if first != nil {
		return nil, first
	}
	if err := ctx.Err(); err != nil {
		return nil, err // nothing failed, and the caller gave up: not every delta was fetched
	}
	result, err := merge.Merge(base, list.Entries)
	if err != nil {
		return nil, fmt.Errorf("merge catalog %s: %w", list.catalog, err)
	}

	// Fire-and-forget on a detached context (an aborted Read must not cancel
	// a snapshot that benefits every later reader), at most one save per
	// catalog in flight. The goroutine gets a private copy: the caller may
	// mutate result while the save is still reading.
	if c.snapProvider != "" && len(list.Entries) >= c.snapMinDeltas {
		if _, busy := c.snapSaving.LoadOrStore(list.catalog, struct{}{}); !busy {
			last, data := list.Entries[len(list.Entries)-1], append([]byte(nil), result...)
			_, _, lastPath, _ := objkey.ParseURI(last.URI)
			go func() {
				defer c.snapSaving.Delete(list.catalog)
				c.saveSnapshotAsync(list.catalog, objkey.ShardOf(lastPath), last.TsSeq, data)
			}()
		}
	}
	return result, nil
}

// fillBodies loads every delta not yet loaded, up to 10 at a time, and
// returns when the fetches it started are over. One that fails is given to
// fail the moment it does. fail ends ctx, and no fetch is started once ctx
// has ended — so a return says nothing about whether every delta was
// loaded: the caller knows from fail and from ctx.
func (c *Client) fillBodies(ctx context.Context, deltas []index.DeltaInfo, fail func(error)) {
	var (
		wg  sync.WaitGroup
		sem = make(chan struct{}, 10)
	)
	for i := range deltas {
		d := &deltas[i]
		if len(d.Body) > 0 {
			continue
		}
		// Known and accepted: the slot is waited for before ctx is looked at.
		// A fetch under way returns as soon as ctx is cancelled, so after a
		// failure or a cancellation that wait is the time one of them takes
		// to notice.
		sem <- struct{}{}
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			if err := c.fetchDelta(ctx, d); err != nil {
				fail(err)
			}
		})
	}
	wg.Wait()
}

// fetchDelta loads one write from its object: the body, and from the
// metadata the upload was signed with, the field path and the merge type.
// An object that is empty or does not carry them is an error in its own
// words — reads would otherwise refetch it forever, or merge it somewhere it
// was never meant to go.
func (c *Client) fetchDelta(ctx context.Context, d *index.DeltaInfo) (err error) {
	defer recovered(d.URI, &err)
	st, path, err := c.locate(storage.Delta, d.URI)
	if err != nil {
		return fmt.Errorf("load delta %s: %w", d.TsSeq, err)
	}
	withMeta, ok := st.(storage.MetaGetter)
	if !ok {
		return fmt.Errorf("load delta %s at %s: %w", d.TsSeq, d.URI, storage.ErrMetaNotSupported)
	}
	data, meta, err := withMeta.GetWithMeta(ctx, path)
	if err != nil {
		return fmt.Errorf("load delta %s: %w", d.TsSeq, err)
	}
	mt, _ := strconv.Atoi(meta[metaMergeType])
	switch {
	case len(data) == 0:
		err = errors.New("is empty")
	case MergeType(mt) < MergeTypeReplace || MergeType(mt) > MergeTypeRFC7396:
		err = fmt.Errorf("has no merge type in its metadata (%s=%q)", metaMergeType, meta[metaMergeType])
	default:
		if err = utils.ValidateFieldPath(meta[metaPath]); err != nil {
			err = fmt.Errorf("has no field path in its metadata (%s=%q)", metaPath, meta[metaPath])
		}
	}
	if err != nil {
		return fmt.Errorf("delta %s: object at %s %w (unblock with RemoveDelta %q)", d.TsSeq, d.URI, err, d.TsSeq.String())
	}
	d.Path, d.MergeType, d.Body = meta[metaPath], MergeType(mt), data
	return nil
}

// fetchSnap fetches the snapshot at uri.
func (c *Client) fetchSnap(ctx context.Context, uri string) (data []byte, err error) {
	defer recovered(uri, &err)
	st, path, err := c.locate(storage.Snap, uri)
	if err != nil {
		return nil, err
	}
	// An empty object is no document, and Lake never saves one. Merged as if
	// it were nothing, the next write would become the whole catalog and be
	// saved as its snapshot, with all that the lost one held gone for good.
	if data, err = st.Get(ctx, path); err == nil && len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("snapshot %s is empty", uri)
	}
	return data, err
}

// locate resolves provider://bucket/path through the Resolver: the storage
// it names, and the object's path in it.
func (c *Client) locate(kind storage.Kind, uri string) (storage.Storage, string, error) {
	provider, bucket, path, err := objkey.ParseURI(uri)
	if err != nil {
		return nil, "", err
	}
	st, err := c.storageFor(kind, provider, bucket)
	return st, path, err
}

// recovered, deferred by a fetch, turns a panic in the Resolver or the
// backend into the fetch's error. Fetches run on goroutines readData
// started, where the caller's own recover cannot reach them, and a panic
// there would end the process.
func recovered(uri string, err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("storage panicked fetching %s: %v", uri, r)
	}
}
