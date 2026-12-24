package main

import (
	"flag"
	"slices"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/dirsync"
)

func TestFlagsAnywhere(t *testing.T) {
	for _, c := range []struct{ args, want string }{
		{"", "false  |"},
		{"a b", "false  |a b"},
		{"--on --name x a b", "true x |a b"},
		{"a --on b --name x", "true x |a b"},
		{"a b --name=x --on", "true x |a b"},
		{"a --name x -- --on b", "false x |a --on b"},
		{"-- --on", "false  |--on"},
		{"a - --on", "true  |a -"},
	} {
		fs := flag.NewFlagSet("test", flag.PanicOnError)
		on := fs.Bool("on", false, "")
		name := fs.String("name", "", "")
		parseFlags(fs, strings.Fields(c.args))
		want, others, _ := strings.Cut(c.want, "|")
		got := map[bool]string{true: "true", false: "false"}[*on] + " " + *name + " "
		if got != want || !slices.Equal(fs.Args(), strings.Fields(others)) || fs.NArg() != len(strings.Fields(others)) {
			t.Errorf("%q: %s%q, want %s", c.args, got, fs.Args(), c.want)
		}
	}
}

// The command of the README: its flags come last.
func TestBackupAddWithFlagsLast(t *testing.T) {
	data, src, home := t.TempDir(), t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	if err := runInit([]string{"--data-dir", data, "--local-dir", t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	if err := runBackup([]string{"add", src, "/backups/blobs", "--snapshot-only", "--pre-hook", "./freeze.sh", "--post-hook", "./thaw.sh", "--data-dir", data}); err != nil {
		t.Fatal(err)
	}
	list, err := dirsync.LoadFolderRegistry(data)
	if err != nil || len(list) != 1 || !list[0].SnapshotOnly || list[0].PreHook != "./freeze.sh" || list[0].PostHook != "./thaw.sh" {
		t.Fatalf("%+v: %v", list, err)
	}
}
