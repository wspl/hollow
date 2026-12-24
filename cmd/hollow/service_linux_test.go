package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSystemdQuote(t *testing.T) {
	for in, want := range map[string]string{
		"/home/me/Hollow Mnt": `"/home/me/Hollow Mnt"`,
		`100%`:                `"100%%"`,
		`$HOME`:               `"$$HOME"`,
		`a"b\c`:               `"a\"b\\c"`,
		"a\nRestart=no":       `"a\nRestart=no"`,
	} {
		if got := systemdQuote(in); got != want {
			t.Errorf("systemdQuote(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestServiceInstallWritesUnit(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "fusermount3"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	data, mnt := filepath.Join(home, "data"), filepath.Join(home, "my drive")

	install := func(args ...string) error {
		return runService(append([]string{"install", "--load=false", "--data-dir", data}, args...))
	}
	if err := install("--mount", mnt); err == nil || !strings.Contains(err.Error(), "hollow init") {
		t.Fatalf("installed without a vault: %v", err)
	}
	if err := runInit([]string{"--data-dir", data}); err != nil {
		t.Fatal(err)
	}
	if err := install(); err == nil || !strings.Contains(err.Error(), "--mount") {
		t.Fatalf("installed without a mountpoint: %v", err)
	}
	unitPath := filepath.Join(home, "config", "systemd", "user", "hollow.service")
	for _, args := range [][]string{
		{"--mount", mnt, "--cache-max-mb", "100", "--", "--sync", "--device-id", "a b"},
		{mnt, "--cache-max-mb", "100", "--", "--sync", "--device-id", "a b"},
	} {
		if err := install(args...); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(unitPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{
			` "mount" "--data-dir" "` + data + `" "--cache-max-mb" "100" `,
			` "--sync" "--device-id" "a b" "` + mnt + "\"\n",
			`ExecStopPost=-"` + filepath.Join(bin, "fusermount3") + `" "-uzq" "` + mnt + "\"\n",
		} {
			if !strings.Contains(string(b), want) {
				t.Errorf("%q: the unit does not contain %q:\n%s", args, want, b)
			}
		}
	}
	if st, err := os.Stat(mnt); err != nil || !st.IsDir() {
		t.Fatalf("the mountpoint was not created: %v", err)
	}
}
