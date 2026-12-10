package index

import (
	"fmt"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// MergeType selects how a write merges into the existing document. The
// numbers are stored — in the metadata of every delta object — so they are
// fixed: a new type takes the next number, and none is ever renumbered or
// reused.
type MergeType int

const (
	MergeTypeReplace MergeType = 1 // simple field set
	MergeTypeRFC7396 MergeType = 2 // JSON Merge Patch
)

// decodeEntry reads one member of a catalog's two zsets. Both hold the same
// thing: the URI of an object, scored by a tsSeq — in the delta log
// "lake3:d:{catalog}" the write's own, in the snapshots "lake3:s:{catalog}"
// the one the snapshot stops at. Nothing else about a write or a snapshot is
// in the index.
//
// A member that is not a provider://bucket/path is an error, and so the read
// of its catalog fails: it is never skipped, and a live snapshot record that
// is one is never taken for "no snapshot".
func decodeEntry(member string, score float64) (TimeSeqID, error) {
	provider, bucket, _, err := objkey.ParseURI(member)
	if err == nil {
		err = utils.ValidateStorageProvider(provider)
	}
	if err == nil {
		err = utils.ValidateStorageBucket(bucket)
	}
	if err != nil {
		return TimeSeqID{}, fmt.Errorf("invalid index entry %q: %w", member, err)
	}
	return TimeSeqIDOfScore(score), nil
}
