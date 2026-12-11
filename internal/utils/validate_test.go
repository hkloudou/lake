package utils

import (
	"strings"
	"testing"
)

func TestValidateCatalog_Accepted(t *testing.T) {
	cases := []string{
		"users",
		"USERS",
		"Users",
		"u",
		"u1",
		"a-b",
		"a_b",
		"a1-b2_c3",
		"tenantA/users",
		"tenant/sub/leaf",
		"_users",          // underscore-led segment OK
		"_common/c42/a-b", // every allowed character class in one name
		"123-tenant",      // digit-led segment OK
		// One "." in front of a segment sets a name apart, in any position.
		".common",
		".system/config",
		"c42/.common/profile",
		"a/.b/.c",
		".snap",                            // nothing before the dot: not a file name Lake could write
		strings.Repeat("a", MaxCatalogLen), // exactly at the length cap
	}
	for _, c := range cases {
		t.Run(c, func(t *testing.T) {
			if err := ValidateCatalog(c); err != nil {
				t.Fatalf("expected accept, got error: %v", err)
			}
		})
	}
}

func TestValidateCatalog_Rejected(t *testing.T) {
	cases := []struct {
		name string
		in   string
	}{
		{"empty", ""},
		{"redis_delim", "tenant:users"},
		{"member_delim", "ten|users"},
		{"paren_open", "(users"},
		{"paren_close", ")users"},
		{"leading_slash", "/users"},
		{"trailing_slash", "users/"},
		{"double_slash", "tenant//users"},
		{"only_slash", "/"},
		{"leading_dash", "-tenant"},
		{"leading_dash_in_segment", "tenant/-users"},
		{"plus", "tenant+users"},
		{"equals", "tenant=users"},
		{"at", "tenant@users"},
		{"hash", "tenant#users"},
		{"dollar", "tenant/$common"},
		{"ampersand", "tenant&users"},
		{"space", "tenant users"},
		{"tab", "tenant\tusers"},
		{"unicode", "\u7528\u6237"},
		{"backslash", "tenant\\users"},
		{"asterisk", "tenant*users"},
		{"question_mark", "tenant?users"},
		{"control_char", "tenant\x00users"},
		// The only "." a segment may have is one in front of it, followed by
		// a letter, a digit or "_". The name is an object path as it is, so
		// "." and ".." must never be segments.
		{"dot_segment", "tenant/./users"},
		{"dot_dot_segment", "tenant/../users"},
		{"only_dot", "."},
		{"only_dot_dot", ".."},
		{"two_leading_dots", "..common"},
		{"dot_then_dash", ".-common"},
		{"trailing_dot", "users."},
		{"dot_inside", "a.b"},
		{"dot_inside_after_a_leading_dot", ".a.b"},
		{"version_like", "v3.0.0-alpha.1"},
		// So no segment can be a file name with an extension, Lake's own
		// files included.
		{"snapshot_file_name", "users/1700000000_5.snap"},
		{"delta_file_name", "users/0123456789abcdef0123456789abcdef.dat"},
		{"extension_in_a_middle_segment", "a.snap/b"},
		{"data", "users/x.data"},
		{"json", "users/config.json"},
		{"xls", "users/report.xls"},
		{"pdf", "users/report.PDF"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := ValidateCatalog(c.in); err == nil {
				t.Fatalf("expected reject for %q, got nil error", c.in)
			}
		})
	}
}

func TestValidateFieldPath(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		wantErr bool
	}{
		// Valid paths
		{"root path", "/", false},
		{"single segment", "/user", false},
		{"multiple segments", "/user/profile", false},
		{"segment with dot", "/user.info", false},
		{"segment with multiple dots", "/user.profile.name", false},
		{"multiple segments with dots", "/user.info/profile.data", false},
		{"segment with hyphen", "/user-name", false},
		{"dots and hyphens together", "/v1.2-beta/a-b.c", false},
		{"segment ends with dot", "/user.", false},
		{"segment ends with hyphen", "/user-", false},
		{"underscore prefix", "/_private", false},
		{"dollar prefix", "/$config", false},
		{"with numbers", "/user123", false},
		{"with underscore", "/user_name", false},
		{"with dollar sign", "/user$val", false},
		{"deep nesting", "/a/b/c/d/e", false},
		{"complex valid path", "/_config/$value/data_info/item123", false},

		// Invalid paths
		{"empty string", "", true},
		{"no leading slash", "user", true},
		{"trailing slash", "/user/", true},
		{"starts with number", "/123", true},
		{"segment starts with hyphen", "/-user", true},
		{"later segment starts with hyphen", "/user/-name", true},
		{"looks like an array index", "/items/0", true},
		{"starts with number, then a dot", "/1.2", true},
		{"contains tilde", "/user~name", true},
		{"contains pipe", "/user|name", true},
		{"contains colon", "/user:name", true},
		{"contains space", "/user name", true},
		{"segment starts with number", "/user/123", true},
		{"double slash", "//", true},
		{"double slash in middle", "/user//profile", true},
		{"contains @ symbol", "/user@host", true},
		{"contains # symbol", "/user#tag", true},
		{"starts with dot", "/.config", true},
		{"segment starts with dot", "/user/.config", true},
		{"contains non-ASCII characters", "/\u7528\u6237", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateFieldPath(tt.path)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateFieldPath(%q) error = %v, wantErr %v", tt.path, err, tt.wantErr)
			}
		})
	}
}

// TestLengthCaps: names are capped at creation and on decode alike (one
// validator, one rule), and the charset rules apply on top of the cap.
func TestLengthCaps(t *testing.T) {
	if err := ValidateCatalog(strings.Repeat("a", MaxCatalogLen)); err != nil {
		t.Errorf("ValidateCatalog at cap: unexpected error: %v", err)
	}
	if err := ValidateCatalog(strings.Repeat("a", MaxCatalogLen+1)); err == nil {
		t.Error("ValidateCatalog over cap: expected error, got nil")
	}
	if err := ValidateFieldPath("/" + strings.Repeat("a", MaxFieldPathLen-1)); err != nil {
		t.Errorf("ValidateFieldPath at cap: unexpected error: %v", err)
	}
	if err := ValidateFieldPath("/" + strings.Repeat("a", MaxFieldPathLen)); err == nil {
		t.Error("ValidateFieldPath over cap: expected error, got nil")
	}
	if err := ValidateCatalog("ten:ant"); err == nil {
		t.Error("ValidateCatalog bad charset: expected error, got nil")
	}
	if err := ValidateFieldPath("no-slash"); err == nil {
		t.Error("ValidateFieldPath bad shape: expected error, got nil")
	}
}

func TestValidateStorageProviderBucket(t *testing.T) {
	valid := []string{"oss", "s3", "cos", "mem", "my-bucket", "b.example", "B_2", "0start",
		strings.Repeat("b", MaxStoragePartLen)} // exactly at the length cap
	for _, s := range valid {
		if err := ValidateStorageProvider(s); err != nil {
			t.Errorf("provider %q: unexpected error: %v", s, err)
		}
		if err := ValidateStorageBucket(s); err != nil {
			t.Errorf("bucket %q: unexpected error: %v", s, err)
		}
	}

	// "/" and ":" would desynchronise BuildURI/ParseURI; the rest are
	// outside the charset, as they are for catalog names.
	invalid := []string{"", "a/b", "a:b", "a|b", ".hidden", "-flag", "\u7a7a", "a b", "a\tb",
		strings.Repeat("b", MaxStoragePartLen+1)}
	for _, s := range invalid {
		if err := ValidateStorageProvider(s); err == nil {
			t.Errorf("provider %q: expected error, got nil", s)
		}
		if err := ValidateStorageBucket(s); err == nil {
			t.Errorf("bucket %q: expected error, got nil", s)
		}
	}
}
