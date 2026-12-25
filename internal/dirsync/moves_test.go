package dirsync

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// Applying a rename made on another device takes files and whole directories away from their old
// place first. A crash at any point must not look like a deletion afterwards.
func TestCrashWhileApplyingRemoteRenames(t *testing.T) {
	renames := map[string][][2]string{
		"file":              {{"f", "g"}},
		"directory":         {{"old", "new"}},
		"into directory":    {{"f", "old/sub/f"}},
		"out of directory":  {{"old/sub/x", "x"}, {"old", "new"}},
		"directories apart": {{"old/sub", "sub"}, {"old", "new"}},
		"swap":              {{"f", "tmp"}, {"h", "f"}, {"tmp", "h"}},
	}
	// How far b got before it died, given the paths in b's staging directory that the pass used.
	points := []string{"taken away", "some taken away", "in place, not recorded"}
	for name, moves := range renames {
		for _, point := range points {
			t.Run(name+","+point, func(t *testing.T) {
				cloud := newFaultyCloud(t)
				a, b := t.TempDir(), t.TempDir()
				ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
				cfg := DefaultConfig(t.TempDir(), [32]byte{1})
				cfg.DeviceID = "b"
				open := func() *Manager {
					m, err := NewManager(cfg, cloud, bidi(b))
					if err != nil {
						t.Fatal(err)
					}
					return m
				}
				mb := open()
				write(t, a, "f", "content of f")
				write(t, a, "h", "content of h")
				write(t, a, "old/y", "content of y")
				write(t, a, "old/sub/x", "content of x")
				write(t, a, "old/sub/deep/z", "content of z")
				syncOK(t, ma, mb)
				for _, mv := range moves {
					rename(t, filepath.Join(a, filepath.FromSlash(mv[0])), filepath.Join(a, filepath.FromSlash(mv[1])))
				}
				syncOK(t, ma)
				want := treeSnapshot(t, a)
				if err := mb.Close(); err != nil {
					t.Fatal(err)
				}

				if point == "in place, not recorded" {
					db, before := filepath.Join(cfg.DataDir, "dirsync"), t.TempDir()
					if err := os.CopyFS(before, os.DirFS(db)); err != nil {
						t.Fatal(err)
					}
					mb = open()
					syncOK(t, mb)
					if err := mb.Close(); err != nil {
						t.Fatal(err)
					}
					if err := os.RemoveAll(db); err != nil {
						t.Fatal(err)
					}
					if err := os.CopyFS(db, os.DirFS(before)); err != nil {
						t.Fatal(err)
					}
				} else {
					// What the first phase does, up to the crash.
					staging := filepath.Join(b, stagingDirName)
					if err := os.Mkdir(staging, 0o700); err != nil {
						t.Fatal(err)
					}
					planned := make(map[string]stagedMove)
					var from []string
					for i, mv := range moves {
						if mv[0] == "tmp" {
							continue
						}
						planned[fmt.Sprintf("item_%d", i)] = stagedMove{From: mv[0], To: mv[1], Else: mv[0]}
						from = append(from, mv[0])
					}
					if err := (&moveLog{root: b}).add(planned); err != nil {
						t.Fatal(err)
					}
					sortPathsDeepFirst(from)
					if point == "some taken away" {
						from = from[:1]
					}
					for _, rel := range from {
						for item, r := range planned {
							if r.From == rel {
								rename(t, filepath.Join(b, filepath.FromSlash(rel)), filepath.Join(staging, item))
							}
						}
					}
				}

				mb = open()
				defer func() { _ = mb.Close() }()
				syncOK(t, mb, ma, mb)
				assertTreesEqual(t, "a", a, "b", b)
				if got := treeSnapshot(t, a); len(got) != len(want) {
					t.Fatalf("lost or added something:\ngot  %v\nwant %v", got, want)
				}
				for rel, v := range want {
					if got := treeSnapshot(t, a)[rel]; got != v {
						t.Fatalf("%s = %q, want %q", rel, got, v)
					}
				}
				if _, err := os.Lstat(filepath.Join(b, stagingDirName)); !os.IsNotExist(err) {
					t.Fatalf("the staging directory is still there: %v", err)
				}
			})
		}
	}
}

// A directory is moved into one that is just as new. Two objects for the new one would look fine
// until it is renamed: only one of them, and not what is in the other, would go along.
func TestMoveIntoNewDirectoryMakesOneObject(t *testing.T) {
	cloud := newFaultyCloud(t)
	a := t.TempDir()
	m := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	write(t, a, "old/sub/x", "x")
	write(t, a, "f", "f")
	syncOK(t, m)
	sub := m.Engine().Project().ByPath["/s/old/sub"].ObjID
	if err := os.MkdirAll(filepath.Join(a, "new/below"), 0o755); err != nil {
		t.Fatal(err)
	}
	rename(t, filepath.Join(a, "old/sub"), filepath.Join(a, "new/below/sub"))
	rename(t, filepath.Join(a, "f"), filepath.Join(a, "new/f"))
	syncOK(t, m)
	for _, p := range []string{"/s/new", "/s/new/below", "/s/new/below/sub"} {
		if pe := m.Engine().Project().ByPath[p]; pe == nil || len(allRemoteObjIDs(pe)) != 1 {
			t.Errorf("%s: %+v", p, pe)
		}
	}
	if got := m.Engine().Project().ByPath["/s/new/below/sub"].ObjID; got != sub {
		t.Errorf("the moved directory was made anew")
	}
}

// A mode that changes along with other things reaches the other devices as well.
func TestModeChangesWithMovesAndFreshFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no modes")
	}
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	for _, name := range []string{"fresh", "copied"} {
		write(t, a, name, "content of "+name)
	}
	syncOK(t, ma, mb)
	if err := os.Chmod(filepath.Join(a, "fresh"), 0o755); err != nil { // its modification time is still recent
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a, "elsewhere"), []byte("content of copied"), 0o755); err != nil { // recognized by content
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(a, "copied")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, ma, mb)
	for _, name := range []string{"fresh", "elsewhere"} {
		if fi, err := os.Stat(filepath.Join(b, name)); err != nil || fi.Mode().Perm() != 0o755 {
			t.Errorf("%s: %v, err=%v", name, fi, err)
		}
	}
}

// Something new has taken the old place before the interrupted move is undone.
func TestUndoneMoveKeepsWhatIsInItsPlace(t *testing.T) {
	root := t.TempDir()
	write(t, root, FolderMarkerName, "")
	write(t, root, stagingDirName+"/item", "moved")
	if err := (&moveLog{root: root}).add(map[string]stagedMove{"item": {From: "d/f", To: "g", Else: "d/f"}}); err != nil {
		t.Fatal(err)
	}
	write(t, root, "d/f", "new")
	if err := recoverMoves(newDirOpener(root, func(applyLog) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if a, b := mustReadFile(t, filepath.Join(root, "d/f")), mustReadFile(t, filepath.Join(root, "d/f (recovered 1)")); a != "new" || b != "moved" {
		t.Fatalf("%q %q", a, b)
	}
}

// Once things are being put in place, old parents may be gone. What is left goes forward, and to its
// old path only if the user has put something else in the new one.
func TestInterruptedPlacingGoesForward(t *testing.T) {
	root := t.TempDir()
	write(t, root, FolderMarkerName, "")
	write(t, root, stagingDirName+"/dir/x", "x")
	write(t, root, stagingDirName+"/taken", "taken")
	write(t, root, stagingDirName+"/over", "over")
	l := &moveLog{root: root}
	if err := l.add(map[string]stagedMove{
		"dir":   {From: "old/sub", To: "new/a/sub", Else: "new/sub"},
		"taken": {From: "f", To: "g", Else: "f"},
		"over":  {From: "gone/h", To: "new/a/sub/x", Else: "h"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := l.placing(); err != nil {
		t.Fatal(err)
	}
	write(t, root, "g", "by the user")
	if err := recoverMoves(newDirOpener(root, func(applyLog) error { return nil })); err != nil {
		t.Fatal(err)
	}
	for rel, want := range map[string]string{"new/a/sub/x": "x", "f": "taken", "g": "by the user", "h": "over"} {
		if got := mustReadFile(t, filepath.Join(root, filepath.FromSlash(rel))); got != want {
			t.Errorf("%s: %q, want %q", rel, got, want)
		}
	}
	for _, rel := range []string{"old", stagingDirName} {
		if _, err := os.Lstat(filepath.Join(root, rel)); !os.IsNotExist(err) {
			t.Errorf("%s exists: %v", rel, err)
		}
	}
}
