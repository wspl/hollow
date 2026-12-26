package hsync

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// contentsOf returns all that a snapshot has, in a fixed order.
func contentsOf(t *testing.T, e *Engine) engineSnapshot {
	t.Helper()
	unsaved := e.unsaved // looking at an engine must not change what it saves
	var raw bytes.Buffer
	err := e.WriteSnapshot(&raw)
	if err != nil {
		t.Fatal(err)
	}
	e.unsaved = unsaved
	var s engineSnapshot
	if err := json.Unmarshal(raw.Bytes(), &s); err != nil {
		t.Fatal(err)
	}
	for _, revs := range s.Revs {
		slices.SortFunc(revs, func(a, b FileRevision) int { return a.OpID.Compare(b.OpID) })
	}
	for _, ids := range s.DroppedRevs {
		slices.SortFunc(ids, OpID.Compare)
	}
	byPack := func(a, b PackRecord) int { return cmp.Compare(a.PackID, b.PackID) }
	slices.SortFunc(s.Packs, byPack)
	slices.SortFunc(s.PendingPacks, byPack)
	slices.SortFunc(s.PackTombstones, func(a, b packTombstone) int { return cmp.Compare(a.PackID, b.PackID) })
	slices.Sort(s.AppliedObjects)
	slices.SortFunc(s.Devices, func(a, b DeviceHeartbeat) int { return cmp.Compare(a.DeviceID, b.DeviceID) })
	return s
}

// text is the same for nil and empty.
func text(v reflect.Value) string {
	raw, err := json.Marshal(v.Interface())
	if err != nil {
		panic(err)
	}
	return strings.NewReplacer("null", "[]", "{}", "[]").Replace(string(raw))
}

// Whatever happens to an engine, its last snapshot and the deltas since then restore it.
func TestDeltasRestoreTheEngine(t *testing.T) {
	for seed := range uint64(40) {
		r := rand.New(rand.NewPCG(seed, 7))
		cloud := newFaultCloud()
		names := []string{"a", "b", "c"}
		engines := make([]*Engine, len(names))
		saved := make([][][]byte, len(names)) // a snapshot, then deltas
		now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		start := func(i int) {
			engines[i] = NewEngine(EngineConfig{DeviceID: names[i], NowFn: func() time.Time { return now }, HeartbeatInterval: time.Hour}, &deviceCloudView{cloud: cloud})
			for k, raw := range saved[i] {
				load := engines[i].ApplyDelta
				if k == 0 {
					load = func(raw []byte) error {
						_, err := engines[i].UnmarshalSnapshot(raw)
						return err
					}
				}
				if err := load(raw); err != nil {
					t.Fatal(err)
				}
			}
		}
		for i := range names {
			start(i)
		}
		deltas := 0
		n := 0
		for range 300 {
			i := r.IntN(len(names))
			e := engines[i]
			now = now.Add(time.Duration(r.IntN(int(20 * time.Minute))))
			var files, dirs []string
			for id, node := range e.State.Nodes {
				if node.ParentObjID == "" || id == TrashObjID {
					continue
				}
				if node.Kind == 1 {
					files = append(files, id)
				} else {
					dirs = append(dirs, id)
				}
			}
			slices.Sort(files)
			slices.Sort(dirs)
			dir := RootObjID
			if len(dirs) > 0 && r.IntN(3) > 0 {
				dir = dirs[r.IntN(len(dirs))]
			}
			n++
			ext := []ExtentRef{{Length: 1, BlobHash: fmt.Sprint("blob", n)}}
			pack := func() {
				id := fmt.Sprintf("p%s%d", names[i], n)
				e.RegisterLocalPack(PackRecord{PackID: id, Blobs: []BlobRecord{{Hash: ext[0].BlobHash, PackID: id}}})
			}
			switch k := r.IntN(14); {
			case k < 2:
				e.LocalCreateDir(dir, fmt.Sprint("d", n%7), 0o755)
			case k < 5:
				pack()
				e.LocalCreateAndPutFile(dir, fmt.Sprint("f", n%7), 0o644, 1, 0, ext)
			case k < 7 && len(files) > 0:
				pack()
				f := files[r.IntN(len(files))]
				e.LocalPutContent(f, e.ActiveHeadIDs(f), 0o644, 1, 0, ext)
			case k == 7 && len(files) > 0:
				e.LocalMove([]string{files[r.IntN(len(files))]}, dir, fmt.Sprint("m", n))
			case k == 8 && len(files)+len(dirs) > 0:
				all := append(files, dirs...)
				id := all[r.IntN(len(all))]
				e.KeepParents(id)
				e.LocalDelete(id)
			case k == 9 && len(files) > 0:
				f := files[r.IntN(len(files))]
				e.LocalChmod(f, 0o600, 1)
				if heads := e.ActiveHeadIDs(f); len(heads) > 1 {
					e.DetachVersion(f, heads[1], RootObjID, fmt.Sprint("copy", n))
				}
			case k == 10:
				if packs := e.KnownPacks(); len(packs) > 0 {
					id := packs[r.IntN(len(packs))].PackID
					e.TombstonePack(id)
					if r.IntN(2) == 0 {
						e.MarkPackHardDeleted(id)
					}
				}
			case k == 11:
				if r.IntN(10) == 0 {
					_, _ = e.WriteCheckpoint(t.Context())
				}
			default:
				cloud.failNextPut.Store(int32(r.IntN(8) / 6))
				if _, err := e.Pull(t.Context()); err == nil {
					_, _ = e.PushWith(t.Context(), func(_ context.Context, hashes []string) (*PackRecord, error) {
						pr := &PackRecord{PackID: fmt.Sprintf("again%s%d", names[i], n)}
						for _, h := range hashes {
							pr.Blobs = append(pr.Blobs, BlobRecord{Hash: h, PackID: pr.PackID})
						}
						return pr, nil
					}, PushOptions{SkipPull: true})
				}
			}

			if r.IntN(3) == 0 {
				raw, err := e.MarshalDelta()
				if err != nil {
					t.Fatal(err)
				}
				switch {
				case raw == nil || r.IntN(20) == 0:
					if raw, _, err = e.MarshalSnapshot(0); err != nil {
						t.Fatal(err)
					}
					saved[i] = [][]byte{raw}
				case r.IntN(15) == 0:
					e.SaveFailed()
					continue
				default:
					deltas++
					saved[i] = append(saved[i], raw)
				}
				proj := e.Project()
				start(i)
				got, want := reflect.ValueOf(contentsOf(t, engines[i])), reflect.ValueOf(contentsOf(t, e))
				for f := range got.NumField() {
					a, b := text(got.Field(f)), text(want.Field(f))
					if a != b {
						t.Fatalf("seed %d: after %d deltas, %s is\n%s\nnot\n%s", seed, len(saved[i])-1, got.Type().Field(f).Name, a, b)
					}
				}
				if got := engines[i].Project(); !reflect.DeepEqual(got, proj) {
					t.Fatalf("seed %d: another file tree", seed)
				}
				if r.IntN(2) == 0 {
					engines[i] = e // the process goes on
				}
			}
		}
		if deltas < 20 {
			t.Fatalf("only %d deltas", deltas)
		}
	}
}
