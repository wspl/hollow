package ignore

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// DefaultPatterns excludes rebuildable build artifacts and OS noise from offload/upload.
var DefaultPatterns = []string{
	"target",
	"node_modules",
	"DerivedData",
	"Intermediate",
	".gradle",
	".build",
	"__pycache__",
	".venv",
	".DS_Store",
	"Thumbs.db",
	"*.tmp",
	"*.swp",
}

type Matcher struct {
	patterns []string
}

func New(extra []string) *Matcher {
	p := make([]string, 0, len(DefaultPatterns)+len(extra))
	p = append(p, DefaultPatterns...)
	for _, x := range extra {
		x = strings.TrimSpace(x)
		if x != "" && !strings.HasPrefix(x, "#") {
			p = append(p, strings.TrimSuffix(x, "/"))
		}
	}
	return &Matcher{patterns: p}
}

// FileName is the file in the root of a folder that holds its rules.
const FileName = ".hollowignore"

// ReadRules returns the rules in r, one per line.
func ReadRules(r io.Reader) ([]string, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	var out []string
	for line := range strings.Lines(strings.TrimPrefix(string(raw), "\ufeff")) { // Notepad likes to add that
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, strings.TrimSuffix(line, "/"))
		}
	}
	return out, nil
}

// ReadDir returns the rules of a folder. have is false if it has no file for them. If there is one that
// cannot be read, nothing in the folder may be uploaded: it could be what the rules exclude.
func ReadDir(dir string) (rules []string, have bool, err error) {
	p := filepath.Join(dir, FileName)
	if fi, err := os.Stat(p); os.IsNotExist(err) || err == nil && fi.IsDir() {
		return nil, false, nil
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	rules, err = ReadRules(f)
	return rules, err == nil, err
}

// LoadFromDir loads DefaultPatterns plus any rules in <dir>/.hollowignore.
func LoadFromDir(dir string) (*Matcher, error) {
	extra, _, err := ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("cannot read the rules of %s: %w", dir, err)
	}
	return New(extra), nil
}

// Match returns true if entry name or relative path should be excluded.
func (m *Matcher) Match(name, relPath string) bool {
	if m == nil {
		return false
	}
	for _, pat := range m.patterns {
		if pat == name {
			return true
		}
		if ok, _ := filepath.Match(pat, name); ok {
			return true
		}
		if strings.Contains(pat, "/") {
			if ok, _ := filepath.Match(pat, filepath.ToSlash(relPath)); ok {
				return true
			}
		}
	}
	return false
}
