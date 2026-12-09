package lake

import (
	"context"

	"github.com/hkloudou/lake/v3/internal/utils"
)

// DeleteCatalog removes a catalog from the index — its delta log and its
// snapshot records — in one step. A read in flight across the delete cannot
// bring the catalog back: its snapshot stops at a write that is no longer in
// the log, and is refused. The catalog may be written again immediately from
// an empty document; its new writes get tsSeqs later than any it had
// before, so nothing computed from the deleted state is taken for the new.
// Returns whether the catalog had any index state.
//
// Objects in storage stay, and so do the catalog's cached samples: they no
// longer match on the next read and are overwritten on the next compute.
// With the index entries gone nothing names the objects any more, so a
// Collect cannot find them either.
//
// DESTRUCTIVE: every write to the catalog disappears from every future read.
func (c *Client) DeleteCatalog(ctx context.Context, catalog string) (bool, error) {
	c.emitEvent(catalog, "DeleteCatalog", nil)
	if err := utils.ValidateCatalog(catalog); err != nil {
		return false, err
	}
	return c.idx.DeleteCatalog(ctx, catalog)
}
