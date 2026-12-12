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
		"_users",          // 以下划线开头的段可以
		"_common/c42/a-b", // 一个名字里包含所有允许的字符类别
		"123-tenant",      // 以数字开头的段可以
		// 段前面的一个 "." 用来把名字区分开，这个段在任何位置都可以。
		".common",
		".system/config",
		"c42/.common/profile",
		"a/.b/.c",
		".snap",                            // 点前面什么都没有：不是 Lake 可能写出的文件名
		strings.Repeat("a", MaxCatalogLen), // 正好等于长度上限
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
		// 段里唯一能有的 "." 是最前面的那一个，后面跟字母、数字或 "_"。这个
		// 名字原样就是对象路径，所以 "." 和 ".." 绝不能成为段。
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
		// 所以任何段都不可能是带扩展名的文件名，Lake 自己的文件也包括在内。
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
		// 合法的路径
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

		// 不合法的路径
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

// TestLengthCaps：名字在创建时和解码时受同样的长度限制（一个校验函数，
// 一条规则），字符集规则在长度上限之外同样适用。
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
		strings.Repeat("b", MaxStoragePartLen)} // 正好等于长度上限
	for _, s := range valid {
		if err := ValidateStorageProvider(s); err != nil {
			t.Errorf("provider %q: unexpected error: %v", s, err)
		}
		if err := ValidateStorageBucket(s); err != nil {
			t.Errorf("bucket %q: unexpected error: %v", s, err)
		}
	}

	// "/" 和 ":" 会让 BuildURI/ParseURI 对不上；其余的不在字符集内，和
	// catalog 名的情况一样。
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
