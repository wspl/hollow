package names

import (
	"encoding/json"
	"math/rand/v2"
	"testing"
	"unicode/utf8"
)

func roundTrip(t *testing.T, name string) {
	t.Helper()
	enc := fromDisk(name, true)
	if !utf8.ValidString(enc) {
		t.Fatalf("%q became %q", name, enc)
	}
	raw, err := json.Marshal(enc)
	if err != nil {
		t.Fatal(err)
	}
	var back string
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if got := toDisk(back, true); got != name {
		t.Fatalf("%q came back as %q", name, got)
	}
}

func TestEveryNameComesBack(t *testing.T) {
	plain := []string{"", "file.txt", "é", "e\u0301", "\u4e2d\u6587\u6587\u4ef6\u540d", "\ufffd", "a\\b", "new\nline", "\U0010FFFD", "\U0010F700", "\U0010F800"}
	for _, name := range plain {
		roundTrip(t, name)
		if got := fromDisk(name, true); got != name {
			t.Errorf("%q became %q", name, got)
		}
	}
	odd := []string{"\xff", "\xfe", "caf\xe9", "\xd6\xd0\xce\xc4.txt", "é\xc3", "\xed\xa0\x80", "\U0010F780", "\U0010F7FFx\xff", "\xf4\x8f", "\xf4\x8f\x9e"}
	for _, name := range odd {
		roundTrip(t, name)
		if got := fromDisk(name, true); got == name {
			t.Errorf("%q was left alone", name)
		}
	}
	seen := make(map[string]string)
	for range 200_000 {
		b := make([]byte, 1+rand.IntN(6))
		for i := range b {
			b[i] = []byte{'a', 0xf4, 0x8f, 0x9e, 0x9f, 0x80, 0xbf, byte(rand.Uint32())}[rand.IntN(8)]
		}
		roundTrip(t, string(b))
		enc := fromDisk(string(b), true)
		if was, ok := seen[enc]; ok && was != string(b) {
			t.Fatalf("%q and %q both became %q", was, b, enc)
		}
		seen[enc] = string(b)
	}
}

// Systems that only have names in Unicode keep the characters, and what they create stays as it is.
func TestOtherSystemsKeepTheCharacters(t *testing.T) {
	enc := fromDisk("caf\xe9", true)
	if got := toDisk(enc, false); got != enc {
		t.Fatalf("got %q", got)
	}
	if got := fromDisk(enc, false); got != enc {
		t.Fatalf("got %q", got)
	}
	if got := fromDisk("\xed\xa0\x80", false); !utf8.ValidString(got) { // half of a surrogate pair, on Windows
		t.Fatalf("got %q", got)
	}
}

func BenchmarkFromDisk(b *testing.B) {
	for b.Loop() {
		FromDisk("some/ordinary/path/to/a/file.txt")
	}
}
