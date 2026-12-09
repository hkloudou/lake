package lake

import (
	"context"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// RemoveDelta is the operator's escape hatch for a poison delta — one whose
// body cannot be merged and therefore fails every read of the catalog. The
// merge error names its tsSeq ("{timestamp}_{seqid}") exactly for this call.
// Only the index entry goes; the body object stays. Returns whether an entry
// was removed.
//
// That is what it is for, and there it is exact: while a delta fails every
// read, no snapshot and no cached sample can hold it.
//
// It is not a way to take back a write that reads fine. A snapshot that has
// absorbed the write keeps it. And when the write is not the catalog's
// newest, a read in flight that listed it can still save a snapshot with it,
// and a cached sample computed with it is served until the catalog's next
// write: nothing marks the catalog as changed. Removing the newest write is
// exact: the snapshot of such a read is refused and the samples recompute.
//
// The write's handle can commit it again: once the entry is gone, a
// WriteNotify with that handle is a new write.
//
// DESTRUCTIVE: the removed write disappears from every future read.
func (c *Client) RemoveDelta(ctx context.Context, catalog, tsSeq string) (bool, error) {
	c.emitEvent(catalog, "RemoveDelta", map[string]any{"tsSeq": tsSeq})
	if err := utils.ValidateCatalog(catalog); err != nil {
		return false, err
	}
	id, err := index.ParseTimeSeqID(tsSeq)
	if err != nil {
		return false, err
	}
	return c.idx.RemoveDelta(ctx, catalog, id)
}
