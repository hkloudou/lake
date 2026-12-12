package lake

import (
	"context"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// ListResult is the read-side view of a catalog: the latest snap (if any)
// and the deltas after it, observed atomically. From the index an entry has
// its TsSeq and URI; a Read* call fetches the objects and stores on Entries
// what they hold — Path, MergeType, Body — so one ListResult must not be read
// from several goroutines at once.
//
// Known and accepted: the fields are exported to be looked at, not changed.
// A read takes them as the state of the catalog. One whose Entries or
// LatestSnap were altered merges a document that never was — and, with a
// snapshot target, saves it as the catalog's snapshot, which a later Collect
// then cuts at. Nothing checks for it: the caller is trusted (see the
// principles in the README), and to read something else it lists again.
type ListResult struct {
	client     *Client
	catalog    string
	LatestSnap *index.SnapInfo
	Entries    []index.DeltaInfo
	Err        error
}

// last is the tsSeq of the most recent change this list observed: the newest
// delta, else the snapshot's stop, else the zero tsSeq "0_0". It identifies
// the state the list observed, and a Sampler compares it to decide whether a
// cached value is still current. A snapshot absorbing the deltas leaves it
// unchanged; a write changes it, and so does removing the newest write or
// deleting the catalog, because no tsSeq is ever issued twice. Removing a
// write that is not the newest leaves it unchanged: see RemoveDelta.
func (m ListResult) last() index.TimeSeqID {
	if n := len(m.Entries); n > 0 {
		return m.Entries[n-1].TsSeq
	}
	if m.LatestSnap != nil {
		return m.LatestSnap.StopTsSeq
	}
	return index.TimeSeqID{}
}

// LastUpdated is the score of the most recent observable change; its whole
// part is that change's Unix time in seconds. It is the same tsSeq a Sampler
// compares to decide whether a cached value is still current.
func (m ListResult) LastUpdated() float64 { return m.last().Score() }

// Exist reports whether the catalog has any persisted state.
func (m ListResult) Exist() bool { return m.LatestSnap != nil || len(m.Entries) > 0 }

// List reads the catalog's live snapshot and the deltas past it in one atomic
// Redis op (so a Collect trimming absorbed entries can never race a read).
func (c *Client) List(ctx context.Context, catalog string) *ListResult {
	c.emitEvent(catalog, "List", nil)
	if err := utils.ValidateCatalog(catalog); err != nil {
		return &ListResult{client: c, catalog: catalog, Err: err}
	}
	return c.toListResult(catalog, c.idx.List(ctx, catalog))
}

// BatchList runs List for many catalogs in one pipelined round-trip.
func (c *Client) BatchList(ctx context.Context, catalogs []string) map[string]*ListResult {
	out := make(map[string]*ListResult, len(catalogs))
	valid := make([]string, 0, len(catalogs))
	for _, cat := range catalogs {
		if _, twice := out[cat]; twice {
			continue // named twice: one listing, one event, one entry
		}
		c.emitEvent(cat, "BatchList", nil)
		out[cat] = &ListResult{client: c, catalog: cat, Err: utils.ValidateCatalog(cat)}
		if out[cat].Err == nil {
			valid = append(valid, cat)
		}
	}
	for cat, l := range c.idx.BatchList(ctx, valid) {
		out[cat] = c.toListResult(cat, l)
	}
	return out
}

func (c *Client) toListResult(catalog string, l index.Listing) *ListResult {
	return &ListResult{client: c, catalog: catalog, LatestSnap: l.Snap, Entries: l.Deltas, Err: l.Err}
}
