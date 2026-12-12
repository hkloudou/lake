package lake

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
)

// ErrPresignNotSupported is returned by NewWriteHandle when the resolved backend
// cannot mint presigned URLs (the memory backend).
var ErrPresignNotSupported = storage.ErrPresignNotSupported

const defaultUploadTTL = 15 * time.Minute

// The metadata a delta object is uploaded with. It is the only record of
// where in the document the write goes and how it merges: the index has the
// object's URI and its place in the order, and nothing else.
const (
	metaPath      = "path"
	metaMergeType = "merge-type"
)

// WriteRequest describes a write about to happen. Provider + Bucket pick
// where the body lands, per write; the index records it as provider://bucket/path.
type WriteRequest struct {
	Catalog   string    `json:"catalog"`
	Path      string    `json:"path"`      // JSON path; "/" means root
	MergeType MergeType `json:"mergeType"` // Replace or RFC7396
	Provider  string    `json:"provider"`
	Bucket    string    `json:"bucket"`

	// Shard spreads a bucket's load. When set, the write's object is stored
	// under a prefix of four hex digits made from it — the first of its MD5,
	// then "~" — in front of the catalog: "e853~/acme/c42/orders/….dat" for
	// the shard "c42". Object stores partition a bucket by key order, and a
	// short hash at the front of the key is their advice for heavy load.
	// The catalog's name does not change, and a snapshot is stored under the
	// prefix of the write it stops at, so readers need to know nothing.
	// Give every write of a catalog the same shard, or its objects end up
	// under several prefixes. Empty means no prefix.
	Shard string `json:"shard,omitempty"`
}

// WriteHandle is what NewWriteHandle returns and WriteNotify consumes: the
// catalog, and the URI of the object the body goes to. Catalog keys the delta
// log and URI is the entry; nothing else about the write is in the handle.
// Its field path and merge type are signed into Upload, are stored with the
// object and are read back from it, so whoever carries the handle cannot
// change them.
//
// Upload is for the caller's PUT and is ignored by WriteNotify, so a client
// may drop it when it notifies. The handle is JSON-serialisable so a non-Go
// client can do the upload and ship it back to a notify endpoint. Who may
// mint or notify is not Lake's concern: authenticate those endpoints at the
// HTTP layer.
//
// Known and accepted: that includes the provider and the bucket in URI.
// WriteNotify checks that the URI is a delta object of Catalog and nothing
// about where it is; Lake resolves whatever provider and bucket a handle
// names. A handle is meant to come back as it was issued — signed by the
// endpoint that minted it, a JWT for instance — so there is no list of
// allowed buckets here, and no parser of URIs for a caller to check one
// with.
type WriteHandle struct {
	Catalog string `json:"catalog"`
	URI     string `json:"uri"` // provider://bucket/key: the write's entry in the index

	// Upload is the presigned PUT the caller performs itself: send the body to
	// URL with Method and every header in Headers, verbatim.
	Upload storage.PresignedUpload `json:"upload,omitzero"`
}

// WriteOption tunes the presign call.
type WriteOption func(*writeOpts)

type writeOpts struct {
	ttl         time.Duration
	contentType string
}

// WithUploadTTL overrides the signed URL validity (default 15 min).
func WithUploadTTL(d time.Duration) WriteOption {
	return func(o *writeOpts) { o.ttl = d }
}

// WithUploadContentType pins Content-Type into the signed URL.
func WithUploadContentType(ct string) WriteOption {
	return func(o *writeOpts) { o.contentType = ct }
}

// NewWriteHandle starts a write: it reserves a UUID, derives the object path
// and signs a PUT URL against the storage that resolve maps req.Provider /
// req.Bucket to — the same Resolver reads use, so the URI recorded in the
// index and the URL the client uploads to can never name different places.
// It needs no Client and no Redis — pure local computation plus one presign
// call — so anything that holds the object store's credentials (an API
// server, a gateway, a batch job pre-minting uploads) can produce handles and
// hand them to WriteNotify. resolve is called once per handle, so it must be
// cheap and safe for concurrent use (see storage.Resolver).
func NewWriteHandle(ctx context.Context, req WriteRequest, resolve storage.Resolver, opts ...WriteOption) (*WriteHandle, error) {
	if err := validateTarget(req.Catalog, req.Provider, req.Bucket); err != nil {
		return nil, err
	}
	if err := utils.ValidateFieldPath(req.Path); err != nil {
		return nil, err
	}
	if req.MergeType < MergeTypeReplace || req.MergeType > MergeTypeRFC7396 {
		return nil, fmt.Errorf("invalid mergeType: %d", req.MergeType)
	}
	if resolve == nil {
		return nil, errors.New("lake: NewWriteHandle requires a storage.Resolver")
	}
	st, err := resolve(storage.Delta, req.Provider, req.Bucket)
	if err != nil {
		return nil, fmt.Errorf("resolve %s://%s: %w", req.Provider, req.Bucket, err)
	}
	if st == nil {
		return nil, fmt.Errorf("resolver returned nil storage for %s://%s", req.Provider, req.Bucket)
	}
	presigner, ok := st.(storage.Presigner)
	if !ok {
		return nil, ErrPresignNotSupported
	}
	if _, ok := st.(storage.MetaGetter); !ok {
		return nil, storage.ErrMetaNotSupported // the write could be uploaded and never read
	}
	o := &writeOpts{ttl: defaultUploadTTL}
	for _, opt := range opts {
		opt(o)
	}
	if o.ttl <= 0 {
		o.ttl = defaultUploadTTL
	} else if o.ttl < time.Second {
		o.ttl = time.Second // presign APIs work in whole seconds
	}

	uuid, err := newUUID()
	if err != nil {
		return nil, fmt.Errorf("generate uuid: %w", err)
	}
	key := objkey.ShardPrefix(req.Shard) + objkey.DeltaPath(req.Catalog, uuid)
	upload, err := presigner.PresignPut(ctx, key, storage.PresignOptions{
		TTL:         o.ttl,
		ContentType: o.contentType,
		UserMetadata: map[string]string{
			metaPath: req.Path, metaMergeType: strconv.Itoa(int(req.MergeType)),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("presign put: %w", err)
	}
	return &WriteHandle{Catalog: req.Catalog, URI: objkey.BuildURI(req.Provider, req.Bucket, key), Upload: upload}, nil
}

// WriteNotify commits a write: allocates a tsSeq and records the object's URI
// at it, in Redis. No storage op — the body is already at handle.URI. A
// handle is committed once: a retry after a lost response returns success
// without appending a second delta, for as long as the write's entry is in
// the catalog's log. A handle notified after its entry was removed — by
// RemoveDelta, by a Collect, or with its catalog by DeleteCatalog — is
// committed as a new write.
//
// Handles round-trip through clients Lake does not trust, so the URI's object
// path must be a delta path of this handle's own Catalog (the catalog, "/", a
// well-formed UUID, ".dat") — a tampered handle can never point one catalog's
// index at another's objects, or at anything that is not a delta. What the
// write does is not in the handle at all. Whether the caller may commit to
// this Catalog, and to the provider and bucket named in the URI, is the HTTP
// layer's decision, made at notify time on the handle it receives.
func (c *Client) WriteNotify(ctx context.Context, h *WriteHandle) error {
	if h == nil {
		return errors.New("nil WriteHandle")
	}
	c.emitEvent(h.Catalog, "WriteNotify", map[string]any{"uri": h.URI})
	provider, bucket, path, err := objkey.ParseURI(h.URI)
	if err != nil {
		return err
	}
	if err := validateTarget(h.Catalog, provider, bucket); err != nil {
		return err
	}
	if !objkey.IsDeltaPath(h.Catalog, path) {
		return fmt.Errorf("handle URI %q is not a delta object of catalog %q", h.URI, h.Catalog)
	}
	_, err = c.idx.Notify(ctx, h.Catalog, h.URI)
	return err
}

// validateTarget is the check both NewWriteHandle and WriteNotify apply to
// where a write goes (the handle is untrusted input).
func validateTarget(catalog, provider, bucket string) error {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return err
	}
	if err := utils.ValidateStorageProvider(provider); err != nil {
		return err
	}
	return utils.ValidateStorageBucket(bucket)
}

// newUUID returns a UUID v4 as 32 lowercase hex chars.
func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return hex.EncodeToString(b[:]), nil
}
