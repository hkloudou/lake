package utils

import (
	"fmt"
	"regexp"
)

// Length caps, in bytes. A catalog is the folder part of every object path
// it owns and of three Redis keys; the field path is stored in the metadata
// of every delta object; provider / bucket are embedded in every URI (real
// object stores impose tighter limits of their own and report them
// themselves).
const (
	MaxCatalogLen     = 128
	MaxFieldPathLen   = 512
	MaxStoragePartLen = 128
)

var (
	// Field path: starts with "/", no trailing "/". A segment starts with a
	// letter, "_" or "$" and goes on with letters, digits, "_", "$", "." and
	// "-". "/" is the only separator: a path is the keys it walks, split
	// there, and no key ever needs escaping. So "/a.b" is the member named
	// "a.b" and "/a/b" is the member "b" of the member "a", as in a JSON
	// Pointer (RFC 6901), where a "." is a character like any other.
	//
	// No segment starts with a digit: a path never addresses an element of
	// an array, and "/items/0" would read as if it did.
	fieldPathRegex = regexp.MustCompile(`^/([a-zA-Z_$][a-zA-Z0-9_$.\-]*(/[a-zA-Z_$][a-zA-Z0-9_$.\-]*)*)?$`)
	// Catalog (and sample indicator): segments joined by single "/". A
	// segment is ASCII letters, digits, "_" and "-", starting with a letter,
	// a digit or "_"; it may carry one "." in front (".common", ".system").
	// There is no "." anywhere else, so "." and ".." are never segments, and
	// no segment has a file extension: the files Lake keeps in a catalog's
	// folder ("{stop}.snap", "{uuid}.dat") sit next to the folders of the
	// catalogs below it, and on a filesystem one path cannot be a file and a
	// folder at once. The name is used as it is in Redis keys and in object
	// paths, so the charset is one that needs no escaping in either (":"
	// delimits Redis keys).
	catalogRegex = regexp.MustCompile(`^\.?[a-zA-Z0-9_][a-zA-Z0-9_\-]*(/\.?[a-zA-Z0-9_][a-zA-Z0-9_\-]*)*$`)
	// Provider / bucket: ParseURI splits on the first "://" and the first
	// "/", so neither part may contain "/" or ":".
	storagePartRegex = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._\-]*$`)
)

func ValidateFieldPath(path string) error {
	if len(path) > MaxFieldPathLen {
		return fmt.Errorf("invalid field path: %d bytes exceeds the %d-byte limit", len(path), MaxFieldPathLen)
	}
	if !fieldPathRegex.MatchString(path) {
		return fmt.Errorf("invalid field path %q: start with /, no trailing /, segments [a-zA-Z_$][a-zA-Z0-9_$.-]*", path)
	}
	return nil
}

func ValidateCatalog(catalog string) error {
	if len(catalog) > MaxCatalogLen {
		return fmt.Errorf("invalid catalog: %d bytes exceeds the %d-byte limit", len(catalog), MaxCatalogLen)
	}
	if !catalogRegex.MatchString(catalog) {
		return fmt.Errorf(`invalid catalog %q: segments of ASCII [a-zA-Z0-9_][a-zA-Z0-9_\-]*, each optionally led by one ".", joined by single "/"`, catalog)
	}
	return nil
}

func ValidateStorageProvider(provider string) error { return validateStoragePart("provider", provider) }
func ValidateStorageBucket(bucket string) error     { return validateStoragePart("bucket", bucket) }

func validateStoragePart(kind, s string) error {
	if len(s) > MaxStoragePartLen {
		return fmt.Errorf("invalid storage %s: %d bytes exceeds the %d-byte limit", kind, len(s), MaxStoragePartLen)
	}
	if !storagePartRegex.MatchString(s) {
		return fmt.Errorf(`invalid storage %s %q: ASCII [a-zA-Z0-9][a-zA-Z0-9._\-]* required`, kind, s)
	}
	return nil
}
