// Package objkey renders Lake's canonical object paths and storage URIs.
// Both are part of the Lake data spec: a delta's URI (provider://bucket/path)
// is a complete, portable object locator that any object-store tool can fetch.
//
// A path is the catalog as it is, then one file name. The catalog charset
// (ASCII letters, digits, "_", "-", a "." only in front of a segment,
// segments joined by "/") needs no escaping in an object key, and object
// stores compare keys byte for byte, so nothing is encoded.
//
// A write may ask for a shard: its path then begins with ShardPrefix, four
// hex digits and "~/", in front of the catalog.
package objkey

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// ShardPrefix is what goes in front of an object's path to spread a bucket's
// load: the first four hex digits of the MD5 of key, then "~/". Object
// stores partition a bucket by key order, and a short hash at the very front
// of the key is their advice for a bucket under heavy load. An empty key
// asks for no shard: the prefix is "".
//
// The "~" after the digits tells a shard from a catalog. "2024" and "cafe"
// are catalog segments too, and "2024/report/x.dat" must not be both an
// object of the catalog "2024/report" and one of "report"; no catalog
// segment holds a "~".
func ShardPrefix(key string) string {
	if key == "" {
		return ""
	}
	sum := md5.Sum([]byte(key))
	return hex.EncodeToString(sum[:2]) + "~/"
}

// ShardOf returns the shard prefix an object path begins with, "" when it
// has none.
func ShardOf(path string) string {
	if len(path) < 6 || path[4:6] != "~/" || !isLowerHex(path[:4]) {
		return ""
	}
	return path[:6]
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// DeltaPath: "{catalog}/{uuid}.dat".
func DeltaPath(catalog, uuid string) string {
	return catalog + "/" + uuid + ".dat"
}

// IsDeltaPath reports whether path is a delta object of catalog: an optional
// shard prefix, then the catalog, "/", a 32-lowercase-hex UUID and ".dat" —
// what DeltaPath produces, with or without a ShardPrefix in front.
// WriteNotify uses it to bind an untrusted handle's URI to the catalog it
// names, without a separate UUID field to disagree with it. A file name
// holds no "/", so an object of the nested catalog "a/b" is never mistaken
// for one of "a".
func IsDeltaPath(catalog, path string) bool {
	path = path[len(ShardOf(path)):]
	pre := catalog + "/"
	if !strings.HasPrefix(path, pre) || !strings.HasSuffix(path, ".dat") {
		return false
	}
	uuid := path[len(pre) : len(path)-len(".dat")]
	return len(uuid) == 32 && isLowerHex(uuid)
}

// SnapPath: "{catalog}/{stopTsSeq}.snap".
func SnapPath(catalog, stopTsSeq string) string {
	return catalog + "/" + stopTsSeq + ".snap"
}

// SnapOrder reads the file name of a snapshot, "{ts}_{seq}.snap", and
// returns its stop as {ts, seq}: the key that orders the snapshots of one
// catalog from oldest to newest. ok is false for any other name.
func SnapOrder(fileName string) (order [2]uint64, ok bool) {
	name, isSnap := strings.CutSuffix(fileName, ".snap")
	if !isSnap {
		return order, false
	}
	ts, seq, hasSeq := strings.Cut(name, "_")
	if !hasSeq {
		return order, false
	}
	for i, p := range []string{ts, seq} {
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil || (len(p) > 1 && p[0] == '0') || p[0] == '+' {
			return [2]uint64{}, false
		}
		order[i] = n
	}
	return order, true
}

// BuildURI assembles "provider://bucket/path".
func BuildURI(provider, bucket, path string) string {
	return provider + "://" + bucket + "/" + path
}

// ParseURI splits "provider://bucket/path" into its three parts.
func ParseURI(uri string) (provider, bucket, path string, err error) {
	scheme, rest, ok := strings.Cut(uri, "://")
	if !ok || scheme == "" {
		return "", "", "", fmt.Errorf("invalid storage URI %q (want provider://bucket/path)", uri)
	}
	bkt, key, ok := strings.Cut(rest, "/")
	if !ok || bkt == "" || key == "" {
		return "", "", "", fmt.Errorf("invalid storage URI %q (want provider://bucket/path)", uri)
	}
	return scheme, bkt, key, nil
}
