package utils

import (
	"fmt"
	"regexp"
	"strings"
)

// Length caps, in bytes. A catalog is the folder part of every object path
// it owns and of two Redis keys; the field path is recorded verbatim in every
// delta member; provider / bucket are embedded in every URI (real object
// stores impose tighter limits of their own and report them themselves).
const (
	MaxCatalogLen     = 128
	MaxFieldPathLen   = 512
	MaxStoragePartLen = 128
)

var (
	// Field path: starts with "/", no trailing "/", segments follow JS
	// variable naming. No "." inside a segment: "/" is the only separator,
	// so a path maps to a gjson path by replacing "/" with "." and nothing
	// ever needs escaping.
	fieldPathRegex = regexp.MustCompile(`^/([a-zA-Z_$][a-zA-Z0-9_$]*(/[a-zA-Z_$][a-zA-Z0-9_$]*)*)?$`)
	// Catalog (and sample indicator): segments of ASCII letters, digits, "_",
	// "." and "-" joined by single "/"; a segment starts with a letter, a
	// digit or "_", so "." and ".." are never segments. The name is used as
	// it is in Redis keys and in object paths, so the charset is one that
	// needs no escaping in either (":" delimits Redis keys).
	catalogRegex = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.\-]*(/[a-zA-Z0-9_][a-zA-Z0-9_.\-]*)*$`)
	// Provider / bucket: ParseURI splits on the first "://" and the first
	// "/", so neither part may contain "/" or ":".
	storagePartRegex = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._\-]*$`)
)

// reservedExtensions are the extensions of the files Lake keeps in a
// catalog's folder: ".snap" and ".dat" today, the rest held back for later
// use. Those files sit next to the folders of the catalogs below it, and on a
// filesystem one path cannot be a file and a folder at once, so no segment of
// a catalog name may end in one of them, in any letter case.
var reservedExtensions = []string{".snap", ".dat", ".json", ".jsonl", ".idx", ".index"}

func ValidateFieldPath(path string) error {
	if len(path) > MaxFieldPathLen {
		return fmt.Errorf("invalid field path: %d bytes exceeds the %d-byte limit", len(path), MaxFieldPathLen)
	}
	if !fieldPathRegex.MatchString(path) {
		return fmt.Errorf("invalid field path %q: start with /, no trailing /, segments [a-zA-Z_$][a-zA-Z0-9_$]* (no dots)", path)
	}
	return nil
}

func ValidateCatalog(catalog string) error {
	if len(catalog) > MaxCatalogLen {
		return fmt.Errorf("invalid catalog: %d bytes exceeds the %d-byte limit", len(catalog), MaxCatalogLen)
	}
	if !catalogRegex.MatchString(catalog) {
		return fmt.Errorf(`invalid catalog %q: segments of ASCII [a-zA-Z0-9_][a-zA-Z0-9_.\-]* joined by single "/"`, catalog)
	}
	for _, segment := range strings.Split(strings.ToLower(catalog), "/") {
		for _, ext := range reservedExtensions {
			if strings.HasSuffix(segment, ext) {
				return fmt.Errorf(`invalid catalog %q: a segment cannot end in %q, in any letter case (reserved for Lake's own files)`, catalog, ext)
			}
		}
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
		return fmt.Errorf(`invalid storage %s %q: ASCII [a-zA-Z0-9][a-zA-Z0-9._\-]* required ("/" ":" "|" forbidden)`, kind, s)
	}
	return nil
}
