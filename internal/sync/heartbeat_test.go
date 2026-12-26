package hsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func countObjects(c *faultCloud, prefix string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for p := range c.objs {
		if strings.HasPrefix(p, prefix) {
			n++
		}
	}
	return n
}

// countingView counts requests and can fail reads of chosen objects.
type countingView struct {
	*deviceCloudView
	mu         sync.Mutex
	puts, gets int
	polls      int
	failGet    func(path string) bool
}

func (v *countingView) PollChanges(ctx context.Context, token string) (string, []CloudObject, bool, error) {
	v.polls++
	return v.deviceCloudView.PollChanges(ctx, token)
}

func (v *countingView) PutObject(ctx context.Context, p string, b []byte) (string, error) {
	v.puts++
	return v.deviceCloudView.PutObject(ctx, p, b)
}

func (v *countingView) GetObject(ctx context.Context, id string) ([]byte, error) {
	v.mu.Lock()
	v.gets++
	fail := v.failGet != nil && v.failGet(id)
	v.mu.Unlock()
	if fail {
		return nil, errors.New("simulated read failure")
	}
	return v.deviceCloudView.GetObject(ctx, id)
}

func newCountingDevice(name string, cloud *faultCloud, start time.Time, feed bool) (*simDevice, *countingView) {
	d := newSimDevice(name, cloud, [32]byte{9}, start, feed)
	v := &countingView{deviceCloudView: d.view}
	d.eng.store = v
	return d, v
}

var hbStart = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// An idle daemon used to publish one heartbeat per second and never removed any.
func TestHeartbeat_IdleDeviceStaysQuiet(t *testing.T) {
	ctx := context.Background()
	for _, feed := range []bool{false, true} {
		t.Run(fmt.Sprintf("feed=%v", feed), func(t *testing.T) {
			cloud := newFaultCloud()
			d, v := newCountingDevice("a", cloud, hbStart, feed)
			d.eng.LocalCreateDir(RootObjID, "x", 0)
			if _, err := d.eng.Push(ctx, nil); err != nil {
				t.Fatal(err)
			}
			saved, puts := d.eng.SaveVersion(), v.puts
			for range 59 * 60 {
				d.advance(time.Second)
				if _, err := d.eng.Push(ctx, nil); err != nil {
					t.Fatal(err)
				}
			}
			if v.puts != puts {
				t.Fatalf("%d uploads during 59 idle minutes", v.puts-puts)
			}
			if got := d.eng.SaveVersion(); got != saved {
				t.Fatalf("idle pushes made the engine state look changed: %d -> %d", saved, got)
			}
			// Liveness has to be refreshed all the same, and old heartbeats have to go.
			for range 30 * 24 {
				d.advance(time.Hour)
				if _, err := d.eng.Push(ctx, nil); err != nil {
					t.Fatal(err)
				}
			}
			if got := v.puts - puts; got != 30*24 {
				t.Fatalf("%d heartbeats in 30 idle days, want one per hour", got)
			}
			if n := countObjects(cloud, PrefixDevices); n != 2 {
				t.Fatalf("%d heartbeat objects left, want the newest 2", n)
			}
		})
	}
}

func TestHeartbeat_FollowsChangesAtMostOncePerGap(t *testing.T) {
	ctx := context.Background()
	cloud := newFaultCloud()
	d, _ := newCountingDevice("a", cloud, hbStart, false)
	opt := PushOptions{HeartbeatMinGap: 30 * time.Second}
	for i := range 120 {
		d.eng.LocalCreateDir(RootObjID, fmt.Sprintf("d%d", i), 0)
		if _, err := d.eng.PushWith(ctx, nil, opt); err != nil {
			t.Fatal(err)
		}
		d.advance(time.Second)
	}
	if d.eng.nextHBSeq > 5 {
		t.Fatalf("%d heartbeats in 2 busy minutes, want about one per 30 s", d.eng.nextHBSeq)
	}
	// Once things calm down, the last changes are still advertised: peers' GC waits for that.
	d.advance(30 * time.Second)
	if _, err := d.eng.PushWith(ctx, nil, opt); err != nil {
		t.Fatal(err)
	}
	if hb := d.eng.devices["a"]; !hb.ObservedVV.Dominates(d.eng.State.VV) {
		t.Fatalf("last heartbeat %v lags behind %v", hb.ObservedVV, d.eng.State.VV)
	}
}

// Every request can fail. A device must never be without a heartbeat in the cloud: peers would
// take themselves for the only device and delete packs without waiting for it.
func TestHeartbeat_NeverMissingWhileReplacing(t *testing.T) {
	ctx := context.Background()
	cloud := newFaultCloud()
	d, v := newCountingDevice("a", cloud, hbStart, false)
	if err := d.eng.PublishHeartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		d.advance(time.Hour)
		if i%3 == 0 {
			cloud.failNextPut.Store(1)
		}
		v.partitioned.Store(i%7 == 0)
		_ = d.eng.PublishHeartbeat(ctx)
		v.partitioned.Store(false)
		n := countObjects(cloud, PrefixDevices)
		if n < 1 || n > 4 {
			t.Fatalf("round %d: %d heartbeat objects", i, n)
		}
	}
	d.advance(time.Hour)
	cloud.failNextPut.Store(0)
	if err := d.eng.PublishHeartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countObjects(cloud, PrefixDevices); n != 2 {
		t.Fatalf("%d heartbeat objects after recovery, want 2", n)
	}
}

func seedBacklog(t *testing.T, cloud *faultCloud, dev string, n int, seen time.Time, vv VersionVector) {
	t.Helper()
	for i := 1; i <= n; i++ {
		enc, err := EncodeHeartbeat([32]byte{9}, &DeviceHeartbeat{
			DeviceID: dev, Seq: uint64(i), SeenAtNS: seen.Add(time.Duration(i-n) * time.Second).UnixNano(), ObservedVV: vv,
		})
		if err != nil {
			t.Fatal(err)
		}
		cloud.objs[HeartbeatObjectPath(dev, uint64(i))] = enc
	}
}

func TestHeartbeat_BacklogIsCheapToReadAndSweepable(t *testing.T) {
	ctx := context.Background()
	cloud := newFaultCloud()
	seedBacklog(t, cloud, "old-laptop", 5000, hbStart, VersionVector{"x": 7})
	seedBacklog(t, cloud, "me", 3000, hbStart, nil)
	d, v := newCountingDevice("me", cloud, hbStart, false)
	if _, err := d.eng.Pull(ctx); err != nil {
		t.Fatal(err)
	}
	if v.gets != 1 {
		t.Fatalf("%d downloads for the heartbeats of one peer, want only the newest", v.gets)
	}
	if hb := d.eng.devices["old-laptop"]; hb.Seq != 5000 || hb.ObservedVV["x"] != 7 {
		t.Fatalf("peer heartbeat not absorbed: %+v", hb)
	}
	// Peers skip sequence numbers they have already seen, so a device whose local counter was lost
	// has to continue above what is in the cloud.
	if err := d.eng.PublishHeartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := cloud.objs[HeartbeatObjectPath("me", 3001)]; !ok {
		t.Fatalf("sequence restarted at %d", d.eng.nextHBSeq)
	}

	if n, err := d.eng.SweepHeartbeats(ctx, "me", 4); err != nil || n != 2999 {
		t.Fatalf("own sweep removed %d, err=%v", n, err)
	}
	if n := countObjects(cloud, PrefixDevices+"old-laptop/"); n != 5000 {
		t.Fatalf("a sweep limited to one device touched another: %d left", n)
	}
	if n, err := d.eng.SweepHeartbeats(ctx, "", 8); err != nil || n != 4998 {
		t.Fatalf("full sweep removed %d, err=%v", n, err)
	}
	fresh, _ := newCountingDevice("newcomer", cloud, hbStart, false)
	if _, err := fresh.eng.Pull(ctx); err != nil {
		t.Fatal(err)
	}
	if got := fresh.eng.devices; got["old-laptop"].Seq != 5000 || got["me"].Seq != 3001 {
		t.Fatalf("after the sweep a new device sees %+v", got)
	}
}

// GC decides by heartbeats. This walks through the whole two-phase deletion with one device that
// is idle for days, to make sure that rare heartbeats only ever delay it.
func TestHeartbeat_RareHeartbeatsKeepGCSafe(t *testing.T) {
	for i, deleted := range []string{"the file", "its directory", "a directory above"} {
		t.Run(deleted, func(t *testing.T) { testRareHeartbeats(t, i) })
	}
}

func testRareHeartbeats(t *testing.T, up int) {
	ctx := context.Background()
	cloud := newFaultCloud()
	a, _ := newCountingDevice("a", cloud, hbStart, true)
	b, _ := newCountingDevice("b", cloud, hbStart, true)
	opt := PushOptions{HeartbeatMinGap: 30 * time.Second}
	tick := func(d time.Duration, devs ...*simDevice) {
		t.Helper()
		a.advance(d)
		b.advance(d)
		for _, dev := range devs {
			if _, err := dev.eng.PushWith(ctx, dev.repackMissingFn(), opt); err != nil {
				t.Fatal(err)
			}
		}
	}
	ext, err := a.uploadRawAsPack([]byte("payload"), false)
	if err != nil {
		t.Fatal(err)
	}
	pack, _ := a.eng.LookupLiveBlob(ext.BlobHash)
	above, _ := a.eng.LocalCreateDir(RootObjID, "above", 0o755)
	dir, _ := a.eng.LocalCreateDir(above, "dir", 0o755)
	file, _, _ := a.eng.LocalCreateAndPutFile(dir, "f", 0, ext.Length, 1, []ExtentRef{ext})
	id := []string{file, dir, above}[up]
	tick(time.Second, a, b, a)

	// B idles for longer than DeviceActiveTTL and polls all the time. It must stay visible.
	for range 20 * 24 * 2 {
		tick(30*time.Minute, a, b)
		if n := len(a.eng.ActiveDevices()); n != 2 {
			t.Fatalf("A sees %d active devices while B is merely idle", n)
		}
	}

	// A deletes the file while B is offline. Nothing may go before B has seen the deletion.
	a.eng.LocalDelete(id)
	for range 5 {
		tick(24*time.Hour, a)
		if tomb, hard, why := a.eng.GCPackSafety(pack.PackID, nil); tomb || hard {
			t.Fatalf("pack released although B has not seen the deletion (%s)", why)
		}
	}
	tick(time.Second, b, a)
	if tomb, hard, why := a.eng.GCPackSafety(pack.PackID, nil); !tomb || hard {
		t.Fatalf("phase 1: tomb=%v hard=%v (%s)", tomb, hard, why)
	}
	a.eng.TombstonePack(pack.PackID)
	for range 3 {
		tick(24*time.Hour, a)
		if _, hard, why := a.eng.GCPackSafety(pack.PackID, nil); hard {
			t.Fatalf("pack deleted although B has not seen the tombstone (%s)", why)
		}
	}
	tick(time.Second, b)
	tick(time.Second, a)
	if _, hard, why := a.eng.GCPackSafety(pack.PackID, nil); !hard {
		t.Fatalf("phase 2 blocked although B has seen the tombstone: %s", why)
	}
}

// A failed download used to move the change-feed cursor past the journal for good.
func TestPull_FailedDownloadIsRetried(t *testing.T) {
	ctx := context.Background()
	cloud := newFaultCloud()
	a, _ := newCountingDevice("a", cloud, hbStart, true)
	b, vb := newCountingDevice("b", cloud, hbStart, true)
	syncAll(t, ctx, []*simDevice{a, b})
	for i := range 3 {
		a.eng.LocalCreateDir(RootObjID, fmt.Sprintf("d%d", i), 0)
		if _, err := a.eng.Push(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	vb.failGet = func(p string) bool { return strings.Contains(p, "seq_000000000002") }
	if _, err := b.eng.Pull(ctx); err == nil {
		t.Fatal("the simulated failure did not surface")
	}
	vb.failGet = nil
	if _, err := b.eng.Pull(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if b.eng.Project().ByPath[fmt.Sprintf("/d%d", i)] == nil {
			t.Fatalf("/d%d never arrived", i)
		}
	}

	// The same for heartbeats, which do not fail the pull.
	vb.failGet = func(p string) bool { return strings.HasPrefix(p, PrefixDevices) }
	a.advance(2 * time.Hour)
	if err := a.eng.PublishHeartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.eng.Pull(ctx); err != nil {
		t.Fatal(err)
	}
	vb.failGet = nil
	if _, err := b.eng.Pull(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := b.eng.devices["a"].Seq, a.eng.nextHBSeq; got != want {
		t.Fatalf("B knows heartbeat %d of A, want %d", got, want)
	}
}

func TestPoll_ReportsNewsWithoutApplyingIt(t *testing.T) {
	ctx := context.Background()
	cloud := newFaultCloud()
	a, _ := newCountingDevice("a", cloud, hbStart, true)
	b, vb := newCountingDevice("b", cloud, hbStart, true)
	syncAll(t, ctx, []*simDevice{a, b})
	saved := b.eng.SaveVersion()
	for range 10 {
		if news, err := b.eng.Poll(ctx); err != nil || news {
			t.Fatalf("idle poll: news=%v err=%v", news, err)
		}
	}
	if b.eng.SaveVersion() != saved {
		t.Fatal("idle polls made the engine state look changed")
	}
	a.eng.LocalCreateDir(RootObjID, "new", 0)
	if _, err := a.eng.Push(ctx, nil); err != nil {
		t.Fatal(err)
	}
	tree := b.eng.TreeVersion()
	for range 3 {
		if news, err := b.eng.Poll(ctx); err != nil || !news {
			t.Fatalf("news=%v err=%v", news, err)
		}
	}
	if b.eng.TreeVersion() != tree || b.eng.Project().ByPath["/new"] != nil {
		t.Fatal("Poll applied remote ops")
	}
	gets, polls := vb.gets, vb.polls
	if _, err := b.eng.Pull(ctx); err != nil || b.eng.Project().ByPath["/new"] == nil {
		t.Fatalf("Pull after Poll missed the change: %v", err)
	}
	if vb.gets == gets {
		t.Fatal("nothing was downloaded")
	}
	if vb.polls != polls {
		t.Fatal("the pull asked again for what the poll had just found")
	}
	a.eng.LocalCreateDir(RootObjID, "newer", 0)
	if _, err := a.eng.Push(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := b.eng.Pull(ctx); err != nil || b.eng.Project().ByPath["/newer"] == nil {
		t.Fatalf("the next Pull used the same answer again: %v", err)
	}
}

// The process dies after the journal upload and before the state is saved. Before the upload, it has
// saved either everything, or only the outbox next to an older state.
func TestPush_CrashAfterUploadReusesNoSequenceNumbers(t *testing.T) {
	for _, onlyOutbox := range []bool{false, true} {
		ctx := context.Background()
		cloud := newFaultCloud()
		a, _ := newCountingDevice("a", cloud, hbStart, true)
		b, _ := newCountingDevice("b", cloud, hbStart, true)
		save := func() []byte {
			t.Helper()
			raw, _, err := a.eng.MarshalSnapshot(0)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
		a.eng.LocalCreateDir(RootObjID, "zero", 0)
		state := save()
		a.eng.RegisterLocalPack(PackRecord{PackID: "p1", RemoteID: "r1", Blobs: []BlobRecord{{Hash: "h1", EncLen: 1, RawLen: 1}}})
		a.eng.LocalCreateDir(RootObjID, "one", 0)
		var outbox []byte
		if onlyOutbox {
			var err error
			if outbox, err = a.eng.MarshalOutbox(); err != nil {
				t.Fatal(err)
			}
		} else {
			state = save()
		}
		if _, err := a.eng.Push(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := b.eng.Pull(ctx); err != nil {
			t.Fatal(err)
		}

		a2, _ := newCountingDevice("a", cloud, hbStart.Add(time.Minute), true)
		if _, err := a2.eng.UnmarshalSnapshot(state); err != nil {
			t.Fatal(err)
		}
		if onlyOutbox {
			if err := a2.eng.RestoreOutbox(outbox); err != nil {
				t.Fatal(err)
			}
		}
		if st := a2.eng.Stats(); st.PendingOps != 2 || st.PendingPacks != 1 {
			t.Fatalf("restored %d ops and %d packs to publish", st.PendingOps, st.PendingPacks)
		}
		a2.eng.LocalCreateDir(RootObjID, "two", 0)
		if n, err := a2.eng.Push(ctx, nil); err != nil || n != 1 {
			t.Fatalf("pushed %d ops, err=%v; want only the new one", n, err)
		}
		if n := countObjects(cloud, PrefixJournals); n != 2 {
			t.Fatalf("%d journals, want 2", n)
		}
		if _, err := b.eng.Pull(ctx); err != nil {
			t.Fatal(err)
		}
		for _, d := range []*simDevice{a2, b} {
			p := d.eng.Project()
			if p.ByPath["/zero"] == nil || p.ByPath["/one"] == nil || p.ByPath["/two"] == nil || len(p.Conflicts) != 0 {
				t.Fatalf("%s lost something: %v", d.name, p.Children["/"])
			}
		}
	}
}

func TestSnapshot_DropsHeartbeatPathsOfOlderVersions(t *testing.T) {
	d, _ := newCountingDevice("a", newFaultCloud(), hbStart, false)
	snap := engineSnapshot{Version: 1, DeviceID: "a", AppliedObjects: []string{JournalObjectPath("b", 1)}}
	for i := range 1000 {
		snap.AppliedObjects = append(snap.AppliedObjects, HeartbeatObjectPath("b", uint64(i)))
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.eng.UnmarshalSnapshot(raw); err != nil {
		t.Fatal(err)
	}
	if len(d.eng.appliedObjects) != 1 || !d.eng.appliedObjects[JournalObjectPath("b", 1)] {
		t.Fatalf("kept %d applied objects, want the one journal", len(d.eng.appliedObjects))
	}
}

func TestCheckpointDue_OnlyAfterChanges(t *testing.T) {
	ctx := context.Background()
	cloud := newFaultCloud()
	a, _ := newCountingDevice("a", cloud, hbStart, true)
	b, _ := newCountingDevice("b", cloud, hbStart, true)
	if a.eng.CheckpointDue() {
		t.Fatal("due without any op")
	}
	a.eng.LocalCreateDir(RootObjID, "x", 0)
	syncAll(t, ctx, []*simDevice{a, b})
	if !a.eng.CheckpointDue() {
		t.Fatal("not due after a change")
	}
	if _, err := a.eng.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if a.eng.CheckpointDue() {
		t.Fatal("still due right after writing one")
	}
	b.eng.LocalCreateDir(RootObjID, "y", 0)
	syncAll(t, ctx, []*simDevice{a, b})
	if !a.eng.CheckpointDue() || !b.eng.CheckpointDue() {
		t.Fatal("not due after a new change")
	}
	if _, err := b.eng.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.eng.Pull(ctx); err != nil {
		t.Fatal(err)
	}
	if a.eng.CheckpointDue() {
		t.Fatal("A would repeat the checkpoint that B has just written")
	}
}

func TestProjectionCacheFollowsEveryChange(t *testing.T) {
	d, _ := newCountingDevice("a", newFaultCloud(), hbStart, false)
	id, _ := d.eng.LocalCreateDir(RootObjID, "x", 0)
	p1 := d.eng.Project()
	if d.eng.Project() != p1 {
		t.Fatal("projected twice without a change")
	}
	d.eng.LocalMove([]string{id}, RootObjID, "y")
	if p := d.eng.Project(); p.ByPath["/y"] == nil || p.ByPath["/x"] != nil {
		t.Fatalf("stale projection: %v", p.Children["/"])
	}
	raw, _, err := d.eng.MarshalSnapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	d.eng.LocalDelete(id)
	if d.eng.Project().ByPath["/y"] != nil {
		t.Fatal("deletion not visible")
	}
	before := d.eng.SaveVersion()
	if _, err := d.eng.UnmarshalSnapshot(raw); err != nil {
		t.Fatal(err)
	}
	if d.eng.Project().ByPath["/y"] == nil || d.eng.SaveVersion() == before {
		t.Fatal("restoring a snapshot kept the old projection or version")
	}
}
