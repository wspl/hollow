package dirsync

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	hsync "github.com/wspl/hollow/internal/sync"
)

func TestRetention(t *testing.T) {
	zone := time.FixedZone("", 8*3600)
	var snaps []hsync.BackupSnapshotSummary
	add := func(prefix, dev string, at time.Time, note string) {
		snaps = append(snaps, hsync.BackupSnapshotSummary{ID: prefix + dev + at.Format("|060102-1504"), RemotePrefix: prefix, DeviceID: dev, CreatedNS: at.UnixNano(), Note: note})
	}
	now := time.Date(2026, 12, 25, 20, 5, 0, 0, zone)
	for h := range 100 * 24 { // one every hour for a hundred days
		add("/db", "a", now.Add(-time.Duration(h)*time.Hour), "")
	}
	add("/db", "a", time.Date(2026, 10, 2, 3, 4, 0, 0, zone), "before the move")
	add("/db", "b", time.Date(2026, 1, 2, 3, 4, 0, 0, zone), "") // a machine that is gone
	add("/other", "a", time.Date(2025, 1, 2, 3, 4, 0, 0, zone), "")
	add("/other", "a", time.Date(2025, 1, 2, 3, 3, 0, 0, zone), "")

	got := Retention{Hourly: 48, Daily: 30, Monthly: -1}.apply(snaps, zone)
	if len(got) != len(snaps) {
		t.Fatalf("%d of %d", len(got), len(snaps))
	}
	count := make(map[string]int)
	var kept []string
	for _, s := range got {
		for _, r := range s.Reasons {
			count[r]++
		}
		if s.Keep != (len(s.Reasons) > 0) {
			t.Errorf("%+v", s)
		}
		if s.Keep && !slices.Contains(s.Reasons, "hourly") {
			kept = append(kept, s.ID)
		}
	}
	if fmt.Sprint(count) != "map[daily:32 hourly:50 monthly:6 newest:3 note:1]" {
		t.Errorf("%v", count)
	}
	for _, id := range []string{"/dba|261130-2305", "/dba|261031-2305", "/dba|260930-2305", "/dba|261002-0304", "/dba|261126-2305"} {
		if !slices.Contains(kept, id) {
			t.Errorf("%s is gone; kept %v", id, kept)
		}
	}
	// The hourly ones have three of the 30 days already, and the daily ones have the last of November.
	if len(kept) != 27+2+1 {
		t.Errorf("kept %d: %v", len(kept), kept)
	}
	// What a prune has kept, the next one keeps as well.
	var left []hsync.BackupSnapshotSummary
	for _, s := range got {
		if s.Keep {
			left = append(left, s.BackupSnapshotSummary)
		}
	}
	for _, s := range (Retention{Hourly: 48, Daily: 30, Monthly: -1}).apply(left, zone) {
		if !s.Keep {
			t.Errorf("%s is deleted by the second prune", s.ID)
		}
	}
	for _, s := range (Retention{Last: 1}).apply(left, zone) {
		if want := s.ID == "/dba|261225-2005" || s.ID == "/dbb|260102-0304" || s.ID == "/othera|250102-0304" || s.Note != ""; s.Keep != want {
			t.Errorf("%s: %v", s.ID, s.Keep)
		}
	}
}

// Old snapshots go, what the others need stays, also while a gc runs, and the next backup is fine.
func TestPruneAndGC(t *testing.T) {
	ctx := context.Background()
	cloud := newFaultyCloud(t)
	clock := newSimClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.Local))
	dirs := map[string]string{"a": t.TempDir(), "b": t.TempDir()}
	machine := make(map[string]*Manager)
	for id, dir := range dirs {
		fc := FolderConfig{ID: "k", LocalDir: dir, RemotePrefix: "/k", Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: true, AutoSnapshot: true}
		machine[id] = newTestPeer(t, cloud, [32]byte{1}, id, clock, []FolderConfig{fc})
	}
	content := make(map[string]string) // of each snapshot
	backup := func(id string, i int) {
		t.Helper()
		text := strings.Repeat(fmt.Sprint(id, i, " "), 20_000)
		write(t, dirs[id], "changes", text)
		write(t, dirs[id], fmt.Sprint("only", i%3), text)
		rep, err := machine[id].SyncOnce(ctx, SyncOptions{})
		if err != nil {
			t.Fatal(err)
		}
		content[rep.Folders[0].SnapshotID] = text
	}
	for i := range 12 {
		backup("a", i)
		if i < 2 {
			backup("b", i)
		}
		clock.Advance(6 * time.Hour)
	}
	keep := Retention{Last: 2, Daily: 2}
	dry, err := machine["a"].PruneBackupSnapshots(ctx, keep, PruneOptions{DryRun: true})
	if err != nil || len(dry) != 12 {
		t.Fatalf("%d %v", len(dry), err)
	}
	if all, err := machine["a"].ListBackupSnapshots(ctx, ""); err != nil || len(all) != 14 {
		t.Fatalf("a dry run has deleted something: %d %v", len(all), err)
	}
	if _, err := machine["a"].PruneBackupSnapshots(ctx, Retention{}, PruneOptions{}); err == nil {
		t.Fatal("pruned without a rule")
	}
	got, err := machine["a"].PruneBackupSnapshots(ctx, keep, PruneOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string]bool)
	for _, s := range got {
		want[s.ID] = s.Keep
	}
	left, err := machine["a"].ListBackupSnapshots(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range left {
		if s.DeviceID == "a" && !want[s.ID] {
			t.Errorf("%s is still there", s.ID)
		}
	}
	if len(left) != 3+2 { // the last two, one of the day before, and both of the other machine
		t.Errorf("%d snapshots are left", len(left))
	}
	var none time.Duration
	gc := func() {
		t.Helper()
		if _, err := machine["a"].RunGCWithOptions(ctx, GCOptions{Permanent: true, AllowRepack: true, MinLiveRatio: 0.9, GracePeriod: &none}); err != nil {
			t.Fatal(err)
		}
	}
	gc()
	backup("a", 100)
	if got, err := machine["a"].PruneBackupSnapshots(ctx, Retention{Last: 1}, PruneOptions{RemotePrefix: "/k"}); err != nil || len(got) != 6 {
		t.Fatalf("%d %v", len(got), err)
	}
	gc()
	left, err = machine["b"].ListBackupSnapshots(ctx, "")
	if err != nil || len(left) != 2 {
		t.Fatalf("%d %v", len(left), err)
	}
	for _, s := range left {
		out := t.TempDir()
		if _, err := machine["b"].RestoreBackupSnapshot(ctx, s.ID, out); err != nil {
			t.Fatal(err)
		}
		if mustReadFile(t, out+"/changes") != content[s.ID] {
			t.Errorf("%s has something else", s.ID)
		}
	}
}
