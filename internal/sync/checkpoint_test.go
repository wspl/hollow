package hsync

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

// checkpointLab has devices whose downloads of checkpoints and journals are counted.
type checkpointLab struct {
	*testing.T
	cloud *faultCloud
	now   time.Time
	names int
}

type labDevice struct {
	*Engine
	view        *labView
	checkpoints int
	journals    int
}

// labView can change what a listing tells.
type labView struct {
	*countingView
	size int64                // of all checkpoints
	at   map[string]time.Time // when objects were written
}

func (v *labView) change(objs []CloudObject) []CloudObject {
	for i := range objs {
		if v.size > 0 && strings.HasPrefix(objs[i].Path, PrefixCheckpoints) {
			objs[i].Size = v.size
		}
		if at, ok := v.at[objs[i].Path]; ok {
			objs[i].ModTime = at
		}
	}
	return objs
}

func (v *labView) ListObjects(ctx context.Context, prefix string) ([]CloudObject, error) {
	objs, err := v.countingView.ListObjects(ctx, prefix)
	return v.change(objs), err
}

func (v *labView) PollChanges(ctx context.Context, token string) (string, []CloudObject, bool, error) {
	next, objs, reset, err := v.countingView.PollChanges(ctx, token)
	return next, v.change(objs), reset, err
}

// noBlobs makes a pack for contents that no device has uploaded.
func noBlobs(_ context.Context, hashes []string) (*PackRecord, error) {
	pr := &PackRecord{PackID: "pack of " + strings.Join(hashes, ","), RemoteID: "r"}
	for _, h := range hashes {
		pr.Blobs = append(pr.Blobs, BlobRecord{Hash: h, PackID: pr.PackID})
	}
	return pr, nil
}

func newCheckpointLab(t *testing.T) *checkpointLab {
	return &checkpointLab{T: t, cloud: newFaultCloud(), now: hbStart}
}

func (l *checkpointLab) device(name string, feed bool) *labDevice {
	d := &labDevice{view: &labView{countingView: &countingView{deviceCloudView: &deviceCloudView{cloud: l.cloud, useFeed: feed}}}}
	d.view.failGet = func(path string) bool {
		if strings.HasPrefix(path, PrefixCheckpoints) {
			d.checkpoints++
		} else if strings.HasPrefix(path, PrefixJournals) {
			d.journals++
		}
		return false
	}
	d.Engine = l.engine(name, d.view)
	return d
}

func (l *checkpointLab) engine(name string, v ObjectStore) *Engine {
	return NewEngine(EngineConfig{DeviceID: name, MasterKey: [32]byte{9}, NowFn: func() time.Time { return l.now }}, v)
}

func (l *checkpointLab) must(err error) {
	l.Helper()
	if err != nil {
		l.Fatal(err)
	}
}

// change publishes n journals.
func (l *checkpointLab) change(d *labDevice, n int) {
	l.Helper()
	for range n {
		l.names++
		create(d.Engine, RootObjID, fmt.Sprint("f", l.names), fmt.Sprint("content", l.names))
		l.push(d)
	}
}

func (l *checkpointLab) push(d *labDevice) {
	l.Helper()
	_, err := d.PushWith(l.Context(), noBlobs, PushOptions{SkipPull: true})
	l.must(err)
}

func (l *checkpointLab) pull(ds ...*labDevice) {
	l.Helper()
	for _, d := range ds {
		_, err := d.PullNow(l.Context())
		l.must(err)
	}
}

func (l *checkpointLab) checkpoint(d *labDevice) {
	l.Helper()
	l.now = l.now.Add(time.Second)
	_, err := d.WriteCheckpoint(l.Context())
	l.must(err)
}

// olderVersion makes the last heartbeat of a device look like one of a version that announces nothing.
func (l *checkpointLab) olderVersion(d *labDevice) {
	l.Helper()
	path := HeartbeatObjectPath(d.DeviceID(), d.nextHBSeq)
	hb, err := DecodeHeartbeat([32]byte{9}, l.cloud.objs[path])
	l.must(err)
	hb.Checkpoint = nil
	l.cloud.objs[path], err = EncodeHeartbeat([32]byte{9}, hb)
	l.must(err)
	self := d.devices[d.DeviceID()]
	self.Checkpoint = nil
	d.devices[d.DeviceID()] = self
}

// expect checks what devices have read since the last time, and that they know the same.
func (l *checkpointLab) expect(d *labDevice, checkpoints, journals int, like *labDevice) {
	l.Helper()
	if d.checkpoints != checkpoints || d.journals != journals {
		l.Errorf("%s has read %d checkpoints and %d journals, not %d and %d", d.DeviceID(), d.checkpoints, d.journals, checkpoints, journals)
	}
	d.checkpoints, d.journals = 0, 0
	if a, b := treeOf(d.Engine), treeOf(like.Engine); !slices.Equal(a, b) {
		l.Errorf("%s sees\n%v\nnot\n%v", d.DeviceID(), a, b)
	}
}

func treeOf(e *Engine) (out []string) {
	for path, pe := range e.Project().ByPath {
		s := fmt.Sprint(path, " ", pe.ObjID, " ", pe.HeadOpID, " ", pe.Mode)
		for _, x := range pe.Extents {
			s += " " + x.BlobHash
			if _, ok := e.LookupLiveBlob(x.BlobHash); !ok && len(e.packs) > 0 {
				s += " (nowhere)"
			}
		}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func TestCheckpointsAreReadWhenNeeded(t *testing.T) {
	for _, feed := range []bool{true, false} {
		run := func(name string, f func(l *checkpointLab, a, b *labDevice)) {
			t.Run(fmt.Sprintf("%s, feed=%v", name, feed), func(t *testing.T) {
				l := newCheckpointLab(t)
				a, b := l.device("a", feed), l.device("b", feed)
				l.change(a, 5)
				l.pull(b)
				l.expect(b, 0, 5, a)
				f(l, a, b)
			})
		}
		run("everything is known", func(l *checkpointLab, a, b *labDevice) {
			l.checkpoint(a)
			news, err := b.Poll(l.Context())
			l.must(err)
			if news {
				l.Error("a checkpoint without anything new is news")
			}
			l.pull(b)
			l.expect(b, 0, 0, a)
			if b.CheckpointDue() {
				l.Error("b would write the same again")
			}
			if b.lastPullAt.IsZero() || !b.appliedObjects[a.checkpoint.Path] {
				l.Error("b will look at it again")
			}
		})
		run("a few journals and a large one", func(l *checkpointLab, a, b *labDevice) {
			l.change(a, 3)
			l.checkpoint(a)
			b.view.size = 100 << 20
			news, err := b.Poll(l.Context())
			l.must(err)
			if !news {
				l.Error("journals are not news")
			}
			l.pull(b)
			l.expect(b, 0, 3, a)
		})
		run("many journals", func(l *checkpointLab, a, b *labDevice) {
			l.change(a, 20)
			l.checkpoint(a)
			l.change(a, 2)
			l.pull(b)
			l.expect(b, 1, 2, a)
		})
		run("a new device", func(l *checkpointLab, a, b *labDevice) {
			l.checkpoint(a)
			l.change(a, 1)
			l.pull(b)
			l.checkpoint(b)
			l.change(a, 1)
			c := l.device("c", feed)
			l.pull(c)
			l.expect(c, 1, 1, a)
		})
		run("the journals are gone", func(l *checkpointLab, a, b *labDevice) {
			l.change(a, 1)
			l.checkpoint(a)
			_, _, err := a.PruneObsoleteJournals(l.Context(), 0)
			l.must(err)
			b.view.size = 100 << 20
			news, err := b.Poll(l.Context())
			l.must(err)
			if !news {
				l.Error("what is only in the checkpoint is not news")
			}
			l.pull(b)
			l.expect(b, 1, 0, a)
		})
		run("a journal goes while it is read", func(l *checkpointLab, a, b *labDevice) {
			l.change(a, 1)
			l.checkpoint(a)
			b.view.size = 100 << 20
			count := b.view.failGet
			b.view.failGet = func(path string) bool {
				if strings.HasPrefix(path, PrefixJournals) {
					l.cloud.mu.Lock()
					delete(l.cloud.objs, path)
					l.cloud.mu.Unlock()
				}
				return count(path)
			}
			if _, err := b.Pull(l.Context()); err == nil {
				l.Error("a journal that is gone is no error")
			}
			b.checkpoints, b.journals = 0, 0
			l.pull(b)
			l.expect(b, 1, 0, a)
		})
		run("of an older version", func(l *checkpointLab, a, b *labDevice) {
			l.checkpoint(a)
			l.olderVersion(a)
			l.pull(b)
			l.expect(b, 1, 0, a)
		})
		run("with something that is not published", func(l *checkpointLab, a, b *labDevice) {
			create(a.Engine, RootObjID, "unpublished", "x")
			if a.CheckpointDue() {
				l.Error("due before that is published")
			}
			l.checkpoint(a)
			l.pull(b)
			l.expect(b, 1, 0, a)
			l.push(a) // a is alive after all
			l.pull(b)
			l.expect(b, 0, 1, a)
		})
	}
}

// Writing a checkpoint is as expensive as the vault is large.
func TestCheckpointsAreWrittenWhenWorthIt(t *testing.T) {
	setup := func(t *testing.T) (*checkpointLab, *labDevice) {
		l := newCheckpointLab(t)
		a := l.device("a", true)
		if a.CheckpointDue() {
			t.Error("due without any change")
		}
		for range 1000 {
			l.names++
			create(a.Engine, RootObjID, fmt.Sprint("f", l.names), fmt.Sprint(l.names))
		}
		l.push(a)
		if !a.CheckpointDue() {
			t.Error("there is none, and none is due")
		}
		l.checkpoint(a)
		a.checkpoint.Size = 20 * journalCost
		if a.CheckpointDue() {
			t.Error("due again without a change")
		}
		return l, a
	}
	due := func(l *checkpointLab, a *labDevice, want bool, when string) {
		l.Helper()
		if a.CheckpointDue() != want {
			l.Errorf("%s: due=%v", when, !want)
		}
	}
	t.Run("many changes", func(t *testing.T) {
		l, a := setup(t)
		for range 3 {
			for range 40 {
				l.names++
				create(a.Engine, RootObjID, fmt.Sprint("f", l.names), fmt.Sprint(l.names))
			}
			l.push(a)
		}
		due(l, a, true, "after a tenth has changed")
	})
	t.Run("many journals", func(t *testing.T) {
		l, a := setup(t)
		l.change(a, 19)
		due(l, a, false, "with 19 journals")
		l.change(a, 1)
		due(l, a, true, "with 20 journals")
	})
	t.Run("time", func(t *testing.T) {
		l, a := setup(t)
		l.now = l.now.Add(100 * time.Hour)
		due(l, a, false, "later, without a change")
		l.checkpoint(a)
		a.checkpoint.Size = 20 * journalCost
		l.change(a, 1)
		due(l, a, false, "after one change")
		l.now = l.now.Add(24 * time.Hour)
		due(l, a, true, "a day later")
	})
	t.Run("a deleted pack", func(t *testing.T) {
		l, a := setup(t)
		a.MarkPackHardDeleted("p")
		due(l, a, true, "while it lists a pack that is gone")
	})
}

// While somebody writes checkpoints all the time, there is always a young one.
func TestPruningBehindYoungCheckpoints(t *testing.T) {
	l := newCheckpointLab(t)
	a := l.device("a", false)
	l.now = time.Now()
	at := make(map[string]time.Time)
	a.view.at = at
	for range 5 {
		l.change(a, 2)
		l.checkpoint(a)
		for p := range l.cloud.objs {
			if _, ok := at[p]; !ok {
				at[p] = l.now
			}
		}
		l.now = l.now.Add(10 * time.Hour)
	}
	// They are 50, 40, 30, 20, and 10 hours old.
	j, c, err := a.PruneObsoleteJournals(t.Context(), 24*time.Hour)
	l.must(err)
	if j != 6 || c != 2 {
		t.Errorf("%d journals and %d checkpoints are gone, not 6 and 2", j, c)
	}
	b := l.device("b", false)
	l.pull(b)
	l.expect(b, 1, 0, a)
}

// Whatever comes when, whoever is away or breaks down, and whenever a gc deletes journals: everybody gets
// everything.
func TestCheckpointsAtRandom(t *testing.T) {
	seeds := 300
	if testing.Short() {
		seeds = 40
	}
	skipped := 0
	for seed := range uint64(seeds) {
		r := rand.New(rand.NewPCG(seed, 3))
		l := newCheckpointLab(t)
		var log []string
		note := func(format string, args ...any) { log = append(log, fmt.Sprintf(format, args...)) }
		type member struct {
			*labDevice
			saved []byte
			old   bool // a version that does not announce its checkpoints
			fresh bool // it has started again, and pulls before it publishes
			fail  int
		}
		var all []*member
		joined := 0
		join := func() {
			m := &member{labDevice: l.device(fmt.Sprintf("d%d", joined), r.IntN(2) == 0), old: r.IntN(5) == 0}
			joined++
			count := m.view.failGet
			m.view.failGet = func(path string) bool {
				count(path)
				if m.fail > 0 {
					m.fail--
					return m.fail == 0
				}
				return false
			}
			all = append(all, m)
			note("%s joins, old=%v", m.DeviceID(), m.old)
		}
		join()
		join()
		written := 0
		for range 80 {
			l.now = l.now.Add(time.Duration(r.IntN(600)) * time.Second)
			m := all[r.IntN(len(all))]
			switch k := r.IntN(20); {
			case k < 6:
				l.names++
				id := create(m.Engine, RootObjID, fmt.Sprint("f", r.IntN(8)), fmt.Sprint("c", l.names))
				note("%s creates %s", m.DeviceID(), id)
			case k < 8:
				for _, pe := range m.Project().ByPath {
					if pe.Path != "/" {
						m.LocalDelete(ids(pe)...)
						note("%s deletes %s", m.DeviceID(), pe.ObjID)
						break
					}
				}
			case k < 11:
				// Before anything is published, the state is saved.
				m.saved, _, _ = m.MarshalSnapshot(0)
				m.fail = max(0, r.IntN(12)-8)
				_, err := m.PushWith(t.Context(), noBlobs, PushOptions{SkipPull: !m.fresh && r.IntN(2) == 0})
				m.fresh = m.fresh && err != nil
				note("%s pushes: %v", m.DeviceID(), err)
				if err == nil && r.IntN(3) == 0 {
					m.saved, _, _ = m.MarshalSnapshot(0)
				}
			case k < 15:
				m.fail = max(0, r.IntN(12)-8)
				news, err := m.Poll(t.Context())
				if err == nil && news {
					_, err = m.Pull(t.Context())
				}
				note("%s pulls: %v, %v", m.DeviceID(), news, err)
			case k < 17:
				if _, err := m.Pull(t.Context()); err != nil { // daemons look before they write one
					break
				}
				m.saved, _, _ = m.MarshalSnapshot(0)
				_, err := m.WriteCheckpoint(t.Context())
				l.must(err)
				if written++; m.old {
					l.olderVersion(m.labDevice)
				}
				note("%s writes %s, %v", m.DeviceID(), m.checkpoint.Path, m.checkpoint.Covered)
			case k == 17:
				j, c, err := m.PruneObsoleteJournals(t.Context(), 0)
				note("%s deletes %d journals and %d checkpoints: %v", m.DeviceID(), j, c, err)
			case k == 18 && m.saved != nil:
				m.Engine, m.fresh = l.engine(m.DeviceID(), m.view), true
				_, err := m.UnmarshalSnapshot(m.saved)
				l.must(err)
				note("%s starts again", m.DeviceID())
			case k == 19 && len(all) < 5:
				join()
			}
		}
		if len(all) > 2 && r.IntN(2) == 0 { // somebody never comes back
			i := r.IntN(len(all))
			note("%s is gone", all[i].DeviceID())
			all = slices.Delete(all, i, i+1)
		}
		join()
		for range 3 {
			for _, m := range all {
				m.fail = 0
				_, err := m.PushWith(t.Context(), noBlobs, PushOptions{})
				l.must(err)
			}
		}
		want := treeOf(all[0].Engine)
		for _, m := range all {
			skipped += written - m.checkpoints
			if got := treeOf(m.Engine); !slices.Equal(got, want) || !m.State.VV.Dominates(all[0].State.VV) {
				t.Fatalf("seed %d: %s sees\n%s\n%v\n%s sees\n%s\n%v\n\n%s", seed, m.DeviceID(), strings.Join(got, "\n"), m.State.VV,
					all[0].DeviceID(), strings.Join(want, "\n"), all[0].State.VV, strings.Join(log, "\n"))
			}
		}
	}
	if skipped < seeds {
		t.Errorf("only %d checkpoints were not read", skipped)
	}
}
