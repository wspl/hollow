package dirsync

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	hsync "github.com/wspl/hollow/internal/sync"
)

// Retention tells which snapshots of a backup to keep: the newest ones, and the newest of each of the last
// hours, days, and so on that have any. A negative number means all of them.
type Retention struct {
	Last, Hourly, Daily, Weekly, Monthly, Yearly int
}

// PrunedSnapshot is a snapshot with what a prune does to it.
type PrunedSnapshot struct {
	hsync.BackupSnapshotSummary
	Keep    bool     `json:"keep"`
	Reasons []string `json:"reasons,omitempty"` // why it is kept
}

// PruneOptions tells which snapshots a prune looks at.
type PruneOptions struct {
	// Only snapshots with this path in the vault, but of all machines. Without it, those of the backups that
	// are registered on this machine, and made by it.
	RemotePrefix string
	DryRun       bool
}

// PruneBackupSnapshots deletes the snapshots that keep does not name, and returns what it has decided for
// each, newest first. The newest one of every backup always stays, and so do those with a note.
func (m *Manager) PruneBackupSnapshots(ctx context.Context, keep Retention, opt PruneOptions) ([]PrunedSnapshot, error) {
	if keep == (Retention{}) {
		return nil, errors.New("nothing says which snapshots to keep")
	}
	all, err := m.ListBackupSnapshots(ctx, opt.RemotePrefix)
	if err != nil {
		return nil, err
	}
	broken := make(map[string]bool) // the next backup deletes them
	unchecked, err := m.state.unchecked()
	if err != nil {
		return nil, err
	}
	for id, s := range unchecked {
		broken[id] = s.Broken
	}
	mine := make(map[string]bool)
	for _, fc := range m.folders {
		if fc.Mode == ModeBackup {
			mine[fc.RemotePrefix] = true
		}
	}
	all = slices.DeleteFunc(all, func(s hsync.BackupSnapshotSummary) bool {
		return broken[s.ID] || opt.RemotePrefix == "" && (!mine[s.RemotePrefix] || s.DeviceID != m.eng.DeviceID())
	})
	out := keep.apply(all, time.Local)
	if opt.DryRun {
		return out, nil
	}
	var old []string
	for _, s := range out {
		if !s.Keep {
			old = append(old, s.ID)
		}
	}
	if len(old) == 0 {
		return out, nil
	}
	deleted, err := hsync.DeleteBackupSnapshots(ctx, m.syncStore, old)
	if err != nil {
		return nil, fmt.Errorf("deleted %d of %d snapshots: %w", len(deleted), len(old), err)
	}
	return out, nil
}

// apply decides for every backup on its own. Two machines that back up to the same path have two backups.
func (r Retention) apply(snaps []hsync.BackupSnapshotSummary, zone *time.Location) []PrunedSnapshot {
	out := make([]PrunedSnapshot, len(snaps))
	for i, s := range snaps {
		out[i].BackupSnapshotSummary = s
	}
	slices.SortStableFunc(out, func(a, b PrunedSnapshot) int {
		return cmp.Or(cmp.Compare(b.CreatedNS, a.CreatedNS), strings.Compare(b.ID, a.ID))
	})
	rules := []struct {
		name   string
		count  int
		period func(t time.Time) string
	}{
		{"last", r.Last, nil},
		{"hourly", r.Hourly, func(t time.Time) string { return t.Format("2006-01-02 15 -0700") }},
		{"daily", r.Daily, func(t time.Time) string { return t.Format("2006-01-02") }},
		{"weekly", r.Weekly, func(t time.Time) string { y, w := t.ISOWeek(); return fmt.Sprint(y, "-", w) }},
		{"monthly", r.Monthly, func(t time.Time) string { return t.Format("2006-01") }},
		{"yearly", r.Yearly, func(t time.Time) string { return t.Format("2006") }},
	}
	type backup struct {
		used   []int
		period []string
	}
	backups := make(map[[2]string]*backup)
	for i := range out {
		s := &out[i]
		key := [2]string{s.RemotePrefix, s.DeviceID}
		b := backups[key]
		if b == nil {
			b = &backup{used: make([]int, len(rules)), period: make([]string, len(rules))}
			backups[key] = b
			s.Reasons = append(s.Reasons, "newest")
		}
		if s.Note != "" {
			s.Reasons = append(s.Reasons, "note")
		}
		for k, rule := range rules {
			if rule.count >= 0 && b.used[k] >= rule.count {
				continue
			}
			if rule.period != nil {
				p := rule.period(time.Unix(0, s.CreatedNS).In(zone))
				if p == b.period[k] {
					continue
				}
				b.period[k] = p
			}
			b.used[k]++
			s.Reasons = append(s.Reasons, rule.name)
		}
		s.Keep = len(s.Reasons) > 0
	}
	return out
}
