// Package storage defines Lake's object-storage contract. Lake itself is
// storage-agnostic — it never imports a cloud SDK. The embedding program
// supplies a Resolver that maps a (kind, provider, bucket) to a bucket-scoped
// Storage; ready-made backends live in optional subpackages (storage/oss,
// storage/file, storage/mem).
package storage

import (
	"context"
	"errors"
	"strconv"
	"time"
)

// Storage is a bucket-scoped object store. A Resolver has already bound it to
// one (provider, bucket), so methods take only the path: the object key
// within the bucket. It fully locates the object and is exactly what Lake
// records in the index as a URI (provider://bucket/path), so the URI is a
// portable locator. Every path is the owning catalog's name, "/", and a file
// name — behind a shard prefix of four hex digits and "~/" when the write
// asked for one.
//
// Get and Put are all a backend needs to hold snapshots. One that holds
// deltas is also a Presigner and a MetaGetter.
type Storage interface {
	Get(ctx context.Context, path string) ([]byte, error)
	Put(ctx context.Context, path string, data []byte) error
}

// Presigner is the write half of holding deltas: a Storage that can mint an
// HTTP-signed URL for a direct client upload, with PresignOptions.UserMetadata
// signed into it so that the object is stored with exactly that metadata.
// The OSS backend implements it; NewWriteHandle returns
// ErrPresignNotSupported for a backend that does not.
type Presigner interface {
	PresignPut(ctx context.Context, path string, opts PresignOptions) (PresignedUpload, error)
}

// MetaGetter is the read half of holding deltas: Get, with the user metadata
// the object was uploaded with. A delta's field path and merge type are kept
// there and nowhere else, so a read needs them back with the body, in the
// same request.
type MetaGetter interface {
	// GetWithMeta returns the object and its user metadata under the keys it
	// was given to PresignPut ("path", not "x-oss-meta-path"), in lower case.
	GetWithMeta(ctx context.Context, path string) (data []byte, meta map[string]string, err error)
}

// Deleter is an optional capability: a Storage that can delete an object.
// Lake deletes only inside Client.Collect.
//
// Deleting an object that is not there is not an error: Delete returns nil
// when the store says the object does not exist. Anything else — no
// permission, no such bucket, a failed request — is an error, and Lake then
// keeps the index entry that names the object.
type Deleter interface {
	Delete(ctx context.Context, path string) error
}

// Kind tells a Resolver which class of object Lake is about to access, so it can
// route by class — pick a storage tier, tag metrics — without inspecting the
// path or relying on bucket naming. Object storage only ever
// holds these two.
type Kind uint8

const (
	Delta Kind = iota // a write's body: client-uploaded, read only until a snapshot absorbs it
	Snap              // a packed checkpoint: read on every read of the catalog
)

// String must stay exhaustive: a future Kind must not be mislabeled as an
// existing one in logs, error messages, or metrics.
func (k Kind) String() string {
	switch k {
	case Delta:
		return "delta"
	case Snap:
		return "snap"
	default:
		return "kind(" + strconv.Itoa(int(k)) + ")"
	}
}

// Resolver maps a (kind, provider, bucket) to a bucket-scoped Storage. It is the
// single storage-injection point of a Lake client (passed to lake.New): kind
// lets it route snapshots and deltas differently even when they share a
// bucket. The implementation owns all credential /
// endpoint / pooling / multi-account routing; Lake only ever calls the returned
// Storage. A Client memoises the result per (kind, provider, bucket) on the
// read path, but NewWriteHandle calls the Resolver for every handle it mints,
// possibly concurrently — so a Resolver must be cheap and safe for concurrent
// use: build SDK clients once outside the closure and only look them up inside
// (the oss / mem backends and cached.Resolver all behave this way).
type Resolver func(kind Kind, provider, bucket string) (Storage, error)

// ProviderType is one kind of storage that can be opened from settings kept
// in Redis (see lake.Providers). A backend package that can be opened this
// way exports one, and none of them is special: lake.Providers is given the
// types a program supports and picks by Name.
type ProviderType struct {
	// Name is the "type" a provider's settings name, such as "oss".
	Name string
	// Open builds a provider from its settings — the JSON kept for it, which
	// also holds the "type" — and returns what hands out its buckets. It is
	// called once, when the settings are read.
	Open func(settings []byte) (func(bucket string) Storage, error)
}

// PresignOptions tunes the signed PUT.
type PresignOptions struct {
	TTL          time.Duration     // signature validity
	UserMetadata map[string]string // signed, and stored as object metadata (x-oss-meta-* on OSS); keys of lower-case letters, digits and "-"
	ContentType  string            // optional; if set, signed and required
}

// PresignedUpload is the JSON-serialisable result handed back to a client.
type PresignedUpload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
}

// ErrDeleteNotSupported is returned when Client.Collect has an object to
// delete in a backend that is not a Deleter.
var ErrDeleteNotSupported = errors.New("storage: this backend cannot delete objects")

// ErrMetaNotSupported is returned when a delta is read from a backend that is
// not a MetaGetter.
var ErrMetaNotSupported = errors.New("storage: this backend cannot return object metadata, so it cannot hold deltas")

// ErrPresignNotSupported is returned by backends without presign capability.
var ErrPresignNotSupported = errors.New("storage: presigned uploads not supported by this backend")
