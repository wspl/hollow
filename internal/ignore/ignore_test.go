package ignore

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMatcherDefaultsAndHollowIgnore(t *testing.T) {
	var nilM *Matcher
	if nilM.Match("target", "target") {
		t.Fatal("nil Matcher should never match")
	}

	dir := t.TempDir()
	// Without .hollowignore, defaults still work.
	m0, err := LoadFromDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, wantSkip := range []string{"node_modules", "target", ".DS_Store", "foo.tmp", "bar.swp", "__pycache__"} {
		if !m0.Match(wantSkip, "sub/"+wantSkip) {
			t.Errorf("expected default ignore on %q", wantSkip)
		}
	}
	if m0.Match("main.go", "cmd/main.go") {
		t.Errorf("unexpected default ignore on main.go")
	}

	// With custom .hollowignore (comments, blanks, trailing slash, glob, path pattern)
	rules := "\ufeff# comment line\n\nbuild_out/\n*.log\ndist/*.map\n"
	if err := os.WriteFile(filepath.Join(dir, ".hollowignore"), []byte(rules), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := LoadFromDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, rel string
		want      bool
	}{
		{"build_out", "build_out", true},
		{"debug.log", "logs/debug.log", true},
		{"app.js.map", "dist/app.js.map", true},
		{"app.js.map", "src/app.js.map", false},
		{"# comment line", "# comment line", false},
		{"README.md", "README.md", false},
	}
	for _, tc := range cases {
		if got := m.Match(tc.name, tc.rel); got != tc.want {
			t.Errorf("Match(%q, %q) = %v, want %v", tc.name, tc.rel, got, tc.want)
		}
	}
}
