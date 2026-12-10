package index

import (
	"encoding/json"
	"fmt"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// MergeType selects how a write merges into the existing document. The
// numbers are stored — in every delta's index entry and in the handle a
// client carries — so they are fixed: a new type takes the next number, and
// none is ever renumbered or reused.
type MergeType int

const (
	MergeTypeReplace MergeType = 1 // simple field set
	MergeTypeRFC7396 MergeType = 2 // JSON Merge Patch
)

// DecodeDeltaMember parses a delta member — the JSON array [mergeType, path,
// uri] the notify script writes via cjson. The write's tsSeq is not in the
// member: it is the score. That is what makes a write's member the same
// every time its handle is notified, and so the one thing notify has to look
// for to know a handle is already committed.
func DecodeDeltaMember(member string, score float64) (*DeltaInfo, error) {
	var arr []json.RawMessage
	if err := json.Unmarshal([]byte(member), &arr); err != nil || len(arr) != 3 {
		return nil, fmt.Errorf("invalid delta member %q", member)
	}
	var mt int
	if err := json.Unmarshal(arr[0], &mt); err != nil || mt < 1 || mt > 2 {
		return nil, fmt.Errorf("invalid merge type in %q", member)
	}
	var path, uri string
	if err := json.Unmarshal(arr[1], &path); err != nil {
		return nil, fmt.Errorf("invalid path in %q: %w", member, err)
	}
	if err := utils.ValidateFieldPath(path); err != nil {
		return nil, fmt.Errorf("invalid path in %q: %w", member, err)
	}
	if err := json.Unmarshal(arr[2], &uri); err != nil || uri == "" {
		return nil, fmt.Errorf("invalid uri in %q", member)
	}
	return &DeltaInfo{Member: member, Score: score, Path: path, TsSeq: TimeSeqIDOfScore(score), MergeType: MergeType(mt), URI: uri}, nil
}

// decodeSnap reads one snapshot record: a member of the catalog's snap zset
// "lake3:s:{catalog}". The member is the URI of the snapshot object and
// nothing else; the stop is the score. A member that is not a
// provider://bucket/path is an error, and so the read of a catalog whose
// live record is one fails: it is never taken for "no snapshot".
func decodeSnap(member string, score float64) (SnapInfo, error) {
	provider, bucket, _, err := objkey.ParseURI(member)
	if err == nil {
		err = utils.ValidateStorageProvider(provider)
	}
	if err == nil {
		err = utils.ValidateStorageBucket(bucket)
	}
	if err != nil {
		return SnapInfo{}, fmt.Errorf("invalid snap record %q: %w", member, err)
	}
	return SnapInfo{StopTsSeq: TimeSeqIDOfScore(score), URI: member}, nil
}
