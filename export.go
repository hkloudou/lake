package lake

import "github.com/hkloudou/lake/v3/internal/index"

// MergeType selects how a Write merges into the existing document. The
// numbers are stored with every write, so they never change.
type MergeType = index.MergeType

const (
	MergeTypeUnknown = index.MergeTypeUnknown // = 0: placeholder for "not set"; a write with it is rejected
	MergeTypeReplace = index.MergeTypeReplace // = 1: simple field set
	MergeTypeRFC7396 = index.MergeTypeRFC7396 // = 2: JSON Merge Patch
)

// SnapInfo records a catalog's latest snapshot point. The snapshot object
// lives at info.URI (provider://bucket/path).
type SnapInfo = index.SnapInfo

// TimeSeqID is the (timestamp, seqid) pair Lake stamps onto every write.
type TimeSeqID = index.TimeSeqID
