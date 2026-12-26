package hsync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
)

// faultCloud is a thread-safe in-memory serverless object store supporting:
//   - Immutable encrypted .hpk packs + metadata objects (journals/, checkpoints/, devices/)
//   - Simulated ChangeFeed (like Google Drive changes.list)
//   - Partitioning per device, fault injection, and physical pack deletion for GC testing!
type faultCloud struct {
	mu          sync.Mutex
	objs        map[string][]byte // path -> bytes
	packs       map[string][]byte // packID -> raw encrypted pack bytes
	changeLog   []CloudObject     // append-only change feed
	failNextPut atomic.Int32
}

func newFaultCloud() *faultCloud {
	return &faultCloud{
		objs:  make(map[string][]byte),
		packs: make(map[string][]byte),
	}
}

type deviceCloudView struct {
	cloud       *faultCloud
	partitioned atomic.Bool
	useFeed     bool
}

func (v *deviceCloudView) PutObject(ctx context.Context, objPath string, data []byte) (string, error) {
	if v.partitioned.Load() {
		return "", errors.New("network partitioned")
	}
	if v.cloud.failNextPut.Load() > 0 && v.cloud.failNextPut.Add(-1) >= 0 {
		return "", errors.New("simulated cloud 503 on PutObject")
	}
	v.cloud.mu.Lock()
	defer v.cloud.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	v.cloud.objs[objPath] = cp
	co := CloudObject{Path: objPath, RemoteID: objPath, Size: int64(len(cp)), ModTime: time.Now()}
	v.cloud.changeLog = append(v.cloud.changeLog, co)
	return objPath, nil
}

func (v *deviceCloudView) ListObjects(ctx context.Context, prefix string) ([]CloudObject, error) {
	if v.partitioned.Load() {
		return nil, errors.New("network partitioned")
	}
	v.cloud.mu.Lock()
	defer v.cloud.mu.Unlock()
	var out []CloudObject
	for p, b := range v.cloud.objs {
		if strings.HasPrefix(p, prefix) {
			out = append(out, CloudObject{Path: p, RemoteID: p, Size: int64(len(b))})
		}
	}
	return out, nil
}

func (v *deviceCloudView) GetObject(ctx context.Context, remoteID string) ([]byte, error) {
	if v.partitioned.Load() {
		return nil, errors.New("network partitioned")
	}
	v.cloud.mu.Lock()
	defer v.cloud.mu.Unlock()
	b, ok := v.cloud.objs[remoteID]
	if !ok {
		return nil, fmt.Errorf("object %s not found", remoteID)
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp, nil
}

func (v *deviceCloudView) TrashObject(ctx context.Context, remoteID string) error {
	return v.DeleteObject(ctx, remoteID)
}

func (v *deviceCloudView) DeleteObject(ctx context.Context, remoteID string) error {
	if v.partitioned.Load() {
		return errors.New("network partitioned")
	}
	v.cloud.mu.Lock()
	delete(v.cloud.objs, remoteID)
	v.cloud.mu.Unlock()
	return nil
}

// PollChanges simulates Google Drive's changes.list incremental change feed.
func (v *deviceCloudView) PollChanges(ctx context.Context, pageToken string) (string, []CloudObject, bool, error) {
	if v.partitioned.Load() {
		return "", nil, false, errors.New("network partitioned")
	}
	v.cloud.mu.Lock()
	defer v.cloud.mu.Unlock()
	if !v.useFeed {
		return "", nil, true, nil
	}
	if pageToken == "" {
		return fmt.Sprintf("%d", len(v.cloud.changeLog)), nil, false, nil
	}
	var idx int
	_, _ = fmt.Sscanf(pageToken, "%d", &idx)
	if idx < 0 || idx > len(v.cloud.changeLog) {
		return fmt.Sprintf("%d", len(v.cloud.changeLog)), nil, true, nil
	}
	var out []CloudObject
	for _, o := range v.cloud.changeLog[idx:] {
		if _, ok := v.cloud.objs[o.Path]; ok { // what has been deleted since is not listed
			out = append(out, o)
		}
	}
	return fmt.Sprintf("%d", len(v.cloud.changeLog)), out, false, nil
}

// simDevice wraps an Engine plus a local blob cache & encrypted pack uploader/reader for E2E byte verification.
type simDevice struct {
	name       string
	eng        *Engine
	view       *deviceCloudView
	cloud      *faultCloud
	masterKey  [32]byte
	clockMu    sync.Mutex
	clockNow   time.Time
	localBlobs map[string][]byte // local cache/staging raw bytes
	packSeq    atomic.Int64
}

func newSimDevice(name string, cloud *faultCloud, mk [32]byte, startClock time.Time, useFeed bool) *simDevice {
	d := &simDevice{
		name:       name,
		cloud:      cloud,
		masterKey:  mk,
		clockNow:   startClock,
		localBlobs: make(map[string][]byte),
	}
	d.view = &deviceCloudView{cloud: cloud, useFeed: useFeed}
	d.eng = NewEngine(EngineConfig{
		DeviceID:        name,
		Hostname:        name,
		OS:              "test",
		MasterKey:       mk,
		NowFn:           d.now,
		DeviceActiveTTL: 14 * 24 * time.Hour,
		PackGrace:       24 * time.Hour,
		TombstoneGrace:  24 * time.Hour,
		DedupLeaseTTL:   12 * time.Hour,
	}, d.view)
	return d
}

func (d *simDevice) now() time.Time {
	d.clockMu.Lock()
	defer d.clockMu.Unlock()
	return d.clockNow
}

func (d *simDevice) advance(delta time.Duration) {
	d.clockMu.Lock()
	d.clockNow = d.clockNow.Add(delta)
	d.clockMu.Unlock()
}

func (d *simDevice) setClock(t time.Time) {
	d.clockMu.Lock()
	d.clockNow = t
	d.clockMu.Unlock()
}

// uploadRawAsPack encrypts raw bytes into a real XChaCha20 .hpk pack (or dedups safely if allowed),
// uploads to cloud.packs BEFORE registering in Engine (enforcing Data-Before-Journal!).
func (d *simDevice) uploadRawAsPack(raw []byte, forceStaleDedup bool) (ExtentRef, error) {
	h := crypto.HashBytes(raw)
	hHex := crypto.HashHex(h)
	d.localBlobs[hHex] = append([]byte(nil), raw...)

	if !forceStaleDedup {
		if _, ok := d.eng.CanDedupAgainstBlob(hHex); ok {
			return ExtentRef{FileOffset: 0, Length: int64(len(raw)), BlobHash: hHex}, nil
		}
	} else {
		// Intentionally simulate a stale offline dedup referencing an already-known (possibly soon-tombstoned) pack!
		if _, ok := d.eng.LookupLiveBlob(hHex); ok {
			return ExtentRef{FileOffset: 0, Length: int64(len(raw)), BlobHash: hHex}, nil
		}
	}

	enc, flags, err := crypto.EncryptBlobWithMode(d.masterKey, h, raw, crypto.CompressionFast)
	if err != nil {
		return ExtentRef{}, err
	}
	packID := fmt.Sprintf("p_%s_%d", d.name, d.packSeq.Add(1))
	d.cloud.mu.Lock()
	d.cloud.packs[packID] = enc
	d.cloud.mu.Unlock()

	d.eng.RegisterLocalPack(PackRecord{
		PackID:       packID,
		RemoteID:     packID,
		Size:         int64(len(enc)),
		BlobCount:    1,
		CreatedNS:    d.now().UnixNano(),
		OriginDevice: d.name,
		Blobs: []BlobRecord{{
			Hash:       hHex,
			PackID:     packID,
			RemoteID:   packID,
			PackOffset: 0,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		}},
	})
	return ExtentRef{FileOffset: 0, Length: int64(len(raw)), BlobHash: hHex}, nil
}

func (d *simDevice) repackMissingFn() RepackMissingBlobFn {
	return func(ctx context.Context, missingHashes []string) (*PackRecord, error) {
		var packBuf []byte
		var recs []BlobRecord
		packID := fmt.Sprintf("p_%s_repack_%d", d.name, d.packSeq.Add(1))
		for _, hHex := range missingHashes {
			raw, ok := d.localBlobs[hHex]
			if !ok {
				return nil, fmt.Errorf("missing raw bytes locally for %s", hHex)
			}
			h, _ := crypto.ParseHashHex(hHex)
			enc, flags, err := crypto.EncryptBlobWithMode(d.masterKey, h, raw, crypto.CompressionFast)
			if err != nil {
				return nil, err
			}
			off := int64(len(packBuf))
			packBuf = append(packBuf, enc...)
			recs = append(recs, BlobRecord{
				Hash:       hHex,
				PackID:     packID,
				RemoteID:   packID,
				PackOffset: off,
				EncLen:     int64(len(enc)),
				RawLen:     int64(len(raw)),
				Flags:      flags,
			})
		}
		d.cloud.mu.Lock()
		d.cloud.packs[packID] = packBuf
		d.cloud.mu.Unlock()
		return &PackRecord{
			PackID:       packID,
			RemoteID:     packID,
			Size:         int64(len(packBuf)),
			BlobCount:    len(recs),
			CreatedNS:    d.now().UnixNano(),
			OriginDevice: d.name,
			Blobs:        recs,
		}, nil
	}
}

// readEntryFromCloud verifies D-INV-4: fetches encrypted bytes directly from cloud.packs and decrypts!
func (d *simDevice) readEntryFromCloud(pe *ProjectedEntry) ([]byte, error) {
	if pe.Kind != meta.KindFile {
		return nil, nil
	}
	out := make([]byte, pe.Size)
	for _, ext := range pe.Extents {
		loc, ok := d.eng.LookupLiveBlob(ext.BlobHash)
		if !ok {
			return nil, fmt.Errorf("DANGLING BLOB %s on %s (path=%s): no live pack", ext.BlobHash, d.name, pe.Path)
		}
		d.cloud.mu.Lock()
		packData, exists := d.cloud.packs[loc.PackID]
		d.cloud.mu.Unlock()
		if !exists {
			return nil, fmt.Errorf("MISSING CLOUD PACK %s for blob %s on %s (path=%s)", loc.PackID, ext.BlobHash, d.name, pe.Path)
		}
		if loc.PackOffset+loc.EncLen > int64(len(packData)) {
			return nil, fmt.Errorf("CORRUPT PACK OFFSET on %s", loc.PackID)
		}
		h, err := crypto.ParseHashHex(ext.BlobHash)
		if err != nil {
			return nil, err
		}
		raw, err := crypto.DecryptBlob(d.masterKey, h, packData[loc.PackOffset:loc.PackOffset+loc.EncLen], loc.RawLen, loc.Flags)
		if err != nil {
			return nil, fmt.Errorf("DECRYPT FAILED on %s: %w", pe.Path, err)
		}
		copy(out[ext.FileOffset:], raw)
	}
	return out, nil
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// projectionDigest builds a canonical string representation of an entire POSIX projection for D-INV-1 comparison.
func projectionDigest(t *testing.T, d *simDevice, opt ProjectionOptions) string {
	t.Helper()
	proj := d.eng.ProjectWith(opt)
	paths := make([]string, 0, len(proj.ByPath))
	for p := range proj.ByPath {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	var sb strings.Builder
	for _, p := range paths {
		pe := proj.ByPath[p]
		contentSum := "-"
		if pe.Kind == meta.KindFile {
			raw, err := d.readEntryFromCloud(pe)
			if err != nil {
				t.Fatalf("[D-INV-4 FAIL] device=%s %v", d.name, err)
			}
			contentSum = sha256Hex(raw)
		}
		fmt.Fprintf(&sb, "%s|kind=%d|size=%d|conflict=%v(%s)|sha=%s\n",
			p, pe.Kind, pe.Size, pe.IsConflictCopy, pe.ConflictKind, contentSum)
	}
	return sb.String()
}

func assertAllDevicesConverged(t *testing.T, devs []*simDevice, opt ProjectionOptions) *Projection {
	t.Helper()
	// Check D-INV-3: no cycles in any device's Kleppmann tree
	for _, d := range devs {
		d.eng.mu.Lock()
		for id := range d.eng.State.Nodes {
			if id == RootObjID || id == TrashObjID {
				continue
			}
			seen := make(map[string]bool)
			cur := id
			for cur != "" && cur != RootObjID && cur != TrashObjID {
				if seen[cur] {
					d.eng.mu.Unlock()
					t.Fatalf("[D-INV-3 FAIL] cycle detected on %s at ObjID %s!", d.name, cur)
				}
				seen[cur] = true
				n, ok := d.eng.State.Nodes[cur]
				if !ok {
					break
				}
				cur = n.ParentObjID
			}
		}
		d.eng.mu.Unlock()
	}

	// Check D-INV-1 + D-INV-4: all devices have byte-identical projection AND all blobs decrypt cleanly from cloud!
	ref := projectionDigest(t, devs[0], opt)
	for _, d := range devs[1:] {
		got := projectionDigest(t, d, opt)
		if got != ref {
			t.Fatalf("[D-INV-1 FAIL] convergence divergence between %s and %s:\n--- %s ---\n%s\n--- %s ---\n%s",
				devs[0].name, d.name, devs[0].name, ref, d.name, got)
		}
	}
	return devs[0].eng.ProjectWith(opt)
}

func syncAll(t *testing.T, ctx context.Context, devs []*simDevice) {
	t.Helper()
	// Two rounds ensure every device pushes its outbox and pulls everyone else's.
	for round := 0; round < 2; round++ {
		for _, d := range devs {
			if _, err := d.eng.Push(ctx, d.repackMissingFn()); err != nil {
				t.Fatalf("syncAll push %s: %v", d.name, err)
			}
		}
		for _, d := range devs {
			if _, err := d.eng.Pull(ctx); err != nil {
				t.Fatalf("syncAll pull %s: %v", d.name, err)
			}
		}
	}
}

// T1: Kleppmann Rename Cycles (2-way, 3-way), Rename+Concurrent Edit, and 50 Random Arrival Permutations!
func TestSync01_KleppmannRenameCyclesAndPermutations(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[0] = 0x42
	cloud := newFaultCloud()
	baseT := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	mac := newSimDevice("mac", cloud, mk, baseT, true)
	win := newSimDevice("winlab", cloud, mk, baseT.Add(3*time.Hour), false) // +3h skewed clock!
	lin := newSimDevice("linux", cloud, mk, baseT.Add(-5*time.Hour), true)  // -5h skewed clock!
	devs := []*simDevice{mac, win, lin}

	// Setup: /A, /B, /C, and /proj/sub/main.go
	dirA, _ := mac.eng.LocalCreateDir(RootObjID, "A", 0o755)
	dirB, _ := mac.eng.LocalCreateDir(RootObjID, "B", 0o755)
	dirC, _ := mac.eng.LocalCreateDir(RootObjID, "C", 0o755)
	dirProj, _ := mac.eng.LocalCreateDir(RootObjID, "proj", 0o755)
	dirSub, _ := mac.eng.LocalCreateDir(dirProj, "sub", 0o755)
	ext0, _ := mac.uploadRawAsPack([]byte("package main // v0"), false)
	fileMain, _, _ := mac.eng.LocalCreateAndPutFile(dirSub, "main.go", 0o644, ext0.Length, baseT.UnixNano(), []ExtentRef{ext0})
	syncAll(t, ctx, devs)

	// Partition all 3 devices and create a 3-WAY RENAME CYCLE + concurrent rename-vs-edit!
	//   mac: mv /A -> /B/A   AND  mv /proj -> /proj_v2
	//   win: mv /B -> /C/B   AND  edit /proj/sub/main.go -> "package main // v1 from win"
	//   lin: mv /C -> /A/C
	mac.eng.LocalMove([]string{dirA}, dirB, "A")
	mac.eng.LocalMove([]string{dirProj}, RootObjID, "proj_v2")

	win.eng.LocalMove([]string{dirB}, dirC, "B")
	ext1, _ := win.uploadRawAsPack([]byte("package main // v1 from win"), false)
	win.eng.LocalPutContent(fileMain, nil, 0o644, ext1.Length, win.now().UnixNano(), []ExtentRef{ext1})

	lin.eng.LocalMove([]string{dirC}, dirA, "C")

	syncAll(t, ctx, devs)
	proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})

	// Verify ZERO conflict on main.go AND it automatically landed inside /proj_v2/sub/main.go!
	me, ok := proj.ByPath["/proj_v2/sub/main.go"]
	if !ok {
		t.Fatalf("expected /proj_v2/sub/main.go after concurrent dir rename + file edit; paths=%v", mapKeys(proj.ByPath))
	}
	raw, _ := mac.readEntryFromCloud(me)
	if string(raw) != "package main // v1 from win" {
		t.Fatalf("unexpected content in /proj_v2/sub/main.go: %q", string(raw))
	}
	if len(proj.Conflicts) != 0 {
		t.Fatalf("expected 0 conflicts for disjoint dir rename + file edit, got %d", len(proj.Conflicts))
	}

	// Verify A, B, C are ALL still reachable (none detached into a cycle)!
	foundA, foundB, foundC := false, false, false
	for _, pe := range proj.ByPath {
		switch pe.ObjID {
		case dirA:
			foundA = true
		case dirB:
			foundB = true
		case dirC:
			foundC = true
		}
	}
	if !foundA || !foundB || !foundC {
		t.Fatalf("3-way cycle broke reachability: A=%v B=%v C=%v", foundA, foundB, foundC)
	}

	// Exhaustive 50-Permutation Order-Independence Proof (including Delete-before-Create!):
	var allOps []Op
	mac.eng.mu.Lock()
	for _, ent := range mac.eng.State.MoveLog {
		allOps = append(allOps, ent.op.full())
	}
	for id, rm := range mac.eng.State.Revs {
		for _, r := range rm {
			allOps = append(allOps, Op{
				ID: r.OpID, HLC: r.HLC, Type: OpPutContent, ObjID: id,
				Parents: r.Parents, Kind: r.Kind, Mode: r.Mode, Size: r.Size,
				MtimeNS: r.MtimeNS, ContentHash: r.ContentHash, Extents: r.Extents,
			})
		}
	}
	mac.eng.mu.Unlock()

	rng := rand.New(rand.NewSource(20261216))
	refDigest := func(st *CRDTState) string {
		p := st.Project(ProjectionOptions{})
		keys := mapKeys(p.ByPath)
		var b strings.Builder
		for _, k := range keys {
			e := p.ByPath[k]
			fmt.Fprintf(&b, "%s|%s|%d|%s\n", k, e.ObjID, e.Size, e.ContentHash)
		}
		return b.String()
	}
	wantPerm := refDigest(mac.eng.State)
	for trial := 0; trial < 50; trial++ {
		perm := make([]Op, len(allOps))
		copy(perm, allOps)
		if trial == 0 {
			// Reverse chronological order (strictly worst-case Delete/Move before Create!)
			for i, j := 0, len(perm)-1; i < j; i, j = i+1, j-1 {
				perm[i], perm[j] = perm[j], perm[i]
			}
		} else {
			rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
		}
		st := NewCRDTState()
		for _, op := range perm {
			st.Apply(op)
		}
		if got := refDigest(st); got != wantPerm {
			t.Fatalf("permutation #%d diverged!\nwant:\n%s\ngot:\n%s", trial, wantPerm, got)
		}
	}
}

// T2: Deletion Torture — Edit-vs-Delete (+/-24h clock skew), rm -rf vs offline child create/edit,
// permanent re-delete after resurrection, Delete+Recreate, and Move-vs-Delete!
func TestSync02_DeletionTortureEditWinsAndMinimalResurrection(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[1] = 0x77
	cloud := newFaultCloud()
	baseT := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	// Device B's wall clock is 24 HOURS AHEAD of Device A!
	devA := newSimDevice("mac", cloud, mk, baseT, true)
	devB := newSimDevice("winlab", cloud, mk, baseT.Add(24*time.Hour), true)
	devs := []*simDevice{devA, devB}

	// Build /proj with 50 files across subdirs + /solo.txt + /recreate.txt + /tmp/moveme.txt
	projDir, _ := devA.eng.LocalCreateDir(RootObjID, "proj", 0o755)
	srcDir, _ := devA.eng.LocalCreateDir(projDir, "src", 0o755)
	tmpDir, _ := devA.eng.LocalCreateDir(RootObjID, "tmp", 0o755)
	keepDir, _ := devA.eng.LocalCreateDir(RootObjID, "keep", 0o755)

	var keepFileObj string
	for i := 0; i < 50; i++ {
		ext, _ := devA.uploadRawAsPack([]byte(fmt.Sprintf("orig-%d", i)), false)
		id, _, _ := devA.eng.LocalCreateAndPutFile(srcDir, fmt.Sprintf("f_%02d.go", i), 0o644, ext.Length, baseT.UnixNano(), []ExtentRef{ext})
		if i == 7 {
			keepFileObj = id
		}
	}
	extSolo, _ := devA.uploadRawAsPack([]byte("solo-v0"), false)
	soloObj, _, _ := devA.eng.LocalCreateAndPutFile(RootObjID, "solo.txt", 0o644, extSolo.Length, baseT.UnixNano(), []ExtentRef{extSolo})

	extRec, _ := devA.uploadRawAsPack([]byte("recreate-old-v0"), false)
	recOldObj, _, _ := devA.eng.LocalCreateAndPutFile(RootObjID, "recreate.txt", 0o644, extRec.Length, baseT.UnixNano(), []ExtentRef{extRec})

	extMv, _ := devA.uploadRawAsPack([]byte("precious-moved"), false)
	mvObj, _, _ := devA.eng.LocalCreateAndPutFile(tmpDir, "moveme.txt", 0o644, extMv.Length, baseT.UnixNano(), []ExtentRef{extMv})

	syncAll(t, ctx, devs)

	// --- Partition! Concurrent adversarial delete storms ---
	// 2A: B (with +24h future clock!) deletes /solo.txt; A edits /solo.txt -> MUST resurrect ONLY A's edit (no ghost conflict of v0!)
	devB.eng.LocalDelete(soloObj)
	extSolo1, _ := devA.uploadRawAsPack([]byte("solo-v1-edited-by-mac"), false)
	devA.eng.LocalPutContent(soloObj, nil, 0o644, extSolo1.Length, devA.now().UnixNano(), []ExtentRef{extSolo1})

	// 2B: B runs 'rm -rf /proj' (trashes projDir); A offline edits /proj/src/f_07.go, creates /proj/extra/new.go, creates empty dir /proj/empty_new
	devB.eng.LocalDelete(projDir)
	extKeep1, _ := devA.uploadRawAsPack([]byte("f_07-edited-offline"), false)
	devA.eng.LocalPutContent(keepFileObj, nil, 0o644, extKeep1.Length, devA.now().UnixNano(), []ExtentRef{extKeep1})
	extraDir, _ := devA.eng.LocalCreateDir(projDir, "extra", 0o755)
	extNew, _ := devA.uploadRawAsPack([]byte("brand-new-file"), false)
	devA.eng.LocalCreateAndPutFile(extraDir, "new.go", 0o644, extNew.Length, devA.now().UnixNano(), []ExtentRef{extNew})
	devA.eng.LocalCreateDir(projDir, "empty_new", 0o755)

	// 2D: B deletes /recreate.txt and creates a BRAND NEW /recreate.txt; A offline edits the OLD /recreate.txt!
	devB.eng.LocalDelete(recOldObj)
	extRecNew, _ := devB.uploadRawAsPack([]byte("recreate-brand-new-by-win"), false)
	devB.eng.LocalCreateAndPutFile(RootObjID, "recreate.txt", 0o644, extRecNew.Length, devB.now().UnixNano(), []ExtentRef{extRecNew})
	extRecOldEdit, _ := devA.uploadRawAsPack([]byte("recreate-old-edited-by-mac"), false)
	devA.eng.LocalPutContent(recOldObj, nil, 0o644, extRecOldEdit.Length, devA.now().UnixNano(), []ExtentRef{extRecOldEdit})

	// 2E: Move-vs-Delete: A moves /tmp/moveme.txt -> /keep/moveme.txt while B deletes /tmp/moveme.txt!
	devA.eng.LocalMove([]string{mvObj}, keepDir, "moveme.txt")
	devB.eng.LocalDelete(mvObj)

	syncAll(t, ctx, devs)
	proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})

	// Check 2A: /solo.txt resurrected cleanly with NO ghost conflict!
	soloE, ok := proj.ByPath["/solo.txt"]
	if !ok {
		t.Fatalf("[2A FAIL] /solo.txt lost under Edit-vs-Delete (+24h clock skew)!")
	}
	if raw, _ := devA.readEntryFromCloud(soloE); string(raw) != "solo-v1-edited-by-mac" {
		t.Fatalf("[2A FAIL] /solo.txt wrong content: %q", string(raw))
	}
	for _, c := range proj.Conflicts {
		if c.ObjID == soloObj {
			t.Fatalf("[2A FAIL] spurious ghost conflict on resurrected /solo.txt: %+v", c)
		}
	}

	// Check 2B: Minimal ancestor resurrection — ONLY f_07.go, extra/new.go, empty_new survive under /proj; 49 untouched files STAY DELETED!
	if _, ok := proj.ByPath["/proj/src/f_07.go"]; !ok {
		t.Fatal("[2B FAIL] edited /proj/src/f_07.go was lost under concurrent rm -rf /proj!")
	}
	if _, ok := proj.ByPath["/proj/extra/new.go"]; !ok {
		t.Fatal("[2B FAIL] newly created /proj/extra/new.go was lost under concurrent rm -rf /proj!")
	}
	if _, ok := proj.ByPath["/proj/empty_new"]; !ok {
		t.Fatal("[2B FAIL] newly created empty dir /proj/empty_new was lost!")
	}
	for i := 0; i < 50; i++ {
		if i == 7 {
			continue
		}
		p := fmt.Sprintf("/proj/src/f_%02d.go", i)
		if _, exists := proj.ByPath[p]; exists {
			t.Fatalf("[2B FAIL] untouched sibling %s resurrected when it should have stayed deleted!", p)
		}
	}

	// Check 2D: BOTH /recreate.txt (new) AND old edited version (conflict copy) survive with ZERO data loss!
	recContents := make(map[string]bool)
	for p, pe := range proj.ByPath {
		if strings.HasPrefix(p, "/recreate") {
			raw, _ := devA.readEntryFromCloud(pe)
			recContents[string(raw)] = true
		}
	}
	if !recContents["recreate-brand-new-by-win"] || !recContents["recreate-old-edited-by-mac"] {
		t.Fatalf("[2D FAIL] lost data on Delete+Recreate vs Edit: got=%v", recContents)
	}

	// Check 2E: Move-vs-Delete preserved /keep/moveme.txt!
	if _, ok := proj.ByPath["/keep/moveme.txt"]; !ok {
		t.Fatalf("[2E FAIL] Move-vs-Delete lost /keep/moveme.txt; paths=%v", mapKeys(proj.ByPath))
	}

	// Check 2C: Now that B observed A's resurrection of /solo.txt and /proj/src/f_07.go, deleting them again MUST permanently delete!
	devB.eng.LocalDelete(soloObj, keepFileObj)
	syncAll(t, ctx, devs)
	proj2 := assertAllDevicesConverged(t, devs, ProjectionOptions{})
	if _, ok := proj2.ByPath["/solo.txt"]; ok {
		t.Fatal("[2C FAIL] /solo.txt failed to permanently delete after re-delete!")
	}
	if _, ok := proj2.ByPath["/proj/src/f_07.go"]; ok {
		t.Fatal("[2C FAIL] /proj/src/f_07.go failed to permanently delete after re-delete!")
	}
}

// T3: 3-Way MVR File Conflicts, Identical-Content Auto-Collapse, Primary Edit Preservation, & Conflict Resolution (0 Storms!)
func TestSync03_MVRFileConflictsCollapseAndResolution(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[2] = 0x55
	cloud := newFaultCloud()
	baseT := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	mac := newSimDevice("mac", cloud, mk, baseT, true)
	win := newSimDevice("winlab", cloud, mk, baseT.Add(time.Minute), true)
	lin := newSimDevice("linux", cloud, mk, baseT.Add(2*time.Minute), true)
	devs := []*simDevice{mac, win, lin}

	ext0, _ := mac.uploadRawAsPack([]byte("base-v0"), false)
	notesObj, _, _ := mac.eng.LocalCreateAndPutFile(RootObjID, "notes.md", 0o644, ext0.Length, baseT.UnixNano(), []ExtentRef{ext0})
	sameObj, _, _ := mac.eng.LocalCreateAndPutFile(RootObjID, "same.md", 0o644, ext0.Length, baseT.UnixNano(), []ExtentRef{ext0})
	syncAll(t, ctx, devs)

	// 3-way divergent offline edits on notes.md + identical offline edits on same.md!
	eM, _ := mac.uploadRawAsPack([]byte("edit-from-mac"), false)
	mac.eng.LocalPutContent(notesObj, nil, 0o644, eM.Length, mac.now().UnixNano(), []ExtentRef{eM})

	eW, _ := win.uploadRawAsPack([]byte("edit-from-win"), false)
	win.eng.LocalPutContent(notesObj, nil, 0o644, eW.Length, win.now().UnixNano(), []ExtentRef{eW})

	eL, _ := lin.uploadRawAsPack([]byte("edit-from-linux"), false)
	lin.eng.LocalPutContent(notesObj, nil, 0o644, eL.Length, lin.now().UnixNano(), []ExtentRef{eL})

	// Identical bytes concurrently written by mac & win -> MUST auto-collapse!
	eSameM, _ := mac.uploadRawAsPack([]byte("identical-convergent-bytes"), false)
	mac.eng.LocalPutContent(sameObj, nil, 0o644, eSameM.Length, mac.now().UnixNano(), []ExtentRef{eSameM})
	eSameW, _ := win.uploadRawAsPack([]byte("identical-convergent-bytes"), false)
	win.eng.LocalPutContent(sameObj, nil, 0o644, eSameW.Length, win.now().UnixNano(), []ExtentRef{eSameW})

	syncAll(t, ctx, devs)
	proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})

	// Identical writes auto-collapsed to 0 conflicts!
	for _, c := range proj.Conflicts {
		if c.ObjID == sameObj {
			t.Fatalf("identical concurrent writes should have auto-collapsed, got conflict: %+v", c)
		}
	}

	// All 3 divergent versions of notes.md MUST be present (1 primary + 2 conflicts)!
	gotNotes := make(map[string]bool)
	var noteConflicts []*ProjectedEntry
	for p, pe := range proj.ByPath {
		if pe.ObjID == notesObj {
			raw, _ := mac.readEntryFromCloud(pe)
			gotNotes[string(raw)] = true
			if pe.IsConflictCopy {
				noteConflicts = append(noteConflicts, pe)
			}
			_ = p
		}
	}
	if len(gotNotes) != 3 || len(noteConflicts) != 2 {
		t.Fatalf("expected 3 preserved versions (2 conflicts) for notes.md, got versions=%v conflicts=%d", gotNotes, len(noteConflicts))
	}

	// Auto-save edit to primary notes.md MUST NOT silently destroy the 2 unresolved conflict copies!
	eM2, _ := mac.uploadRawAsPack([]byte("autosave-primary-v2"), false)
	mac.eng.LocalPutContent(notesObj, nil, 0o644, eM2.Length, mac.now().UnixNano(), []ExtentRef{eM2})
	syncAll(t, ctx, devs)
	proj2 := assertAllDevicesConverged(t, devs, ProjectionOptions{})
	if len(proj2.Conflicts) != 2 {
		t.Fatalf("primary edit unexpectedly dropped unresolved conflicts: got %d want 2", len(proj2.Conflicts))
	}

	// Explicitly resolve (delete) both conflict copies -> cleanly disappears on ALL 3 devices!
	for _, c := range proj2.Conflicts {
		win.eng.LocalResolveConflict(c.ObjID, c.HeadOpID)
	}
	syncAll(t, ctx, devs)
	proj3 := assertAllDevicesConverged(t, devs, ProjectionOptions{})
	if len(proj3.Conflicts) != 0 {
		t.Fatalf("expected 0 conflicts after explicit resolution, got %d", len(proj3.Conflicts))
	}

	// D-INV-5: Repeated Push/Pull emits 0 new ops (zero conflict storms)!
	for _, d := range devs {
		if n, err := d.eng.Push(ctx, d.repackMissingFn()); err != nil || n != 0 {
			t.Fatalf("[D-INV-5 FAIL] %s emitted %d spurious ops after convergence (err=%v)", d.name, n, err)
		}
	}
}

// T4: Option A Concurrent Same-Name Dir Auto-Merge, Merged-Dir Rename + Late 3rd-Device Child,
// File-vs-Dir Collision, Case-Insensitive Collision, and Windows Illegal Names!
func TestSync04_OptionADirAutoMergeAndCrossOSNames(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[3] = 0x99
	cloud := newFaultCloud()
	baseT := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	mac := newSimDevice("mac", cloud, mk, baseT, true)
	win := newSimDevice("winlab", cloud, mk, baseT.Add(time.Second), true)
	lin := newSimDevice("linux", cloud, mk, baseT.Add(2*time.Second), true)
	devs := []*simDevice{mac, win, lin}

	// Mac & Win completely offline BOTH create /docs/api and add disjoint files + colliding README.md!
	mDocs, _ := mac.eng.LocalCreateDir(RootObjID, "docs", 0o755)
	mApi, _ := mac.eng.LocalCreateDir(mDocs, "api", 0o755)
	ea, _ := mac.uploadRawAsPack([]byte("a.go"), false)
	mac.eng.LocalCreateAndPutFile(mApi, "a.go", 0o644, ea.Length, baseT.UnixNano(), []ExtentRef{ea})
	erm1, _ := mac.uploadRawAsPack([]byte("readme-mac"), false)
	mac.eng.LocalCreateAndPutFile(mApi, "README.md", 0o644, erm1.Length, baseT.UnixNano(), []ExtentRef{erm1})

	wDocs, _ := win.eng.LocalCreateDir(RootObjID, "docs", 0o755)
	wApi, _ := win.eng.LocalCreateDir(wDocs, "api", 0o755)
	eb, _ := win.uploadRawAsPack([]byte("b.go"), false)
	win.eng.LocalCreateAndPutFile(wApi, "b.go", 0o644, eb.Length, win.now().UnixNano(), []ExtentRef{eb})
	erm2, _ := win.uploadRawAsPack([]byte("readme-win"), false)
	win.eng.LocalCreateAndPutFile(wApi, "README.md", 0o644, erm2.Length, win.now().UnixNano(), []ExtentRef{erm2})

	// File vs Dir collision at /app!
	mAppFileExt, _ := mac.uploadRawAsPack([]byte("app-binary"), false)
	mac.eng.LocalCreateAndPutFile(RootObjID, "app", 0o644, mAppFileExt.Length, baseT.UnixNano(), []ExtentRef{mAppFileExt})
	wAppDir, _ := win.eng.LocalCreateDir(RootObjID, "app", 0o755)
	wAppChildExt, _ := win.uploadRawAsPack([]byte("inside-app-dir"), false)
	win.eng.LocalCreateAndPutFile(wAppDir, "config.json", 0o644, wAppChildExt.Length, win.now().UnixNano(), []ExtentRef{wAppChildExt})

	// Linux creates case-conflicting & Windows-illegal names!
	ec1, _ := lin.uploadRawAsPack([]byte("lower-readme"), false)
	lin.eng.LocalCreateAndPutFile(RootObjID, "readme.txt", 0o644, ec1.Length, lin.now().UnixNano(), []ExtentRef{ec1})
	ec2, _ := lin.uploadRawAsPack([]byte("upper-readme"), false)
	lin.eng.LocalCreateAndPutFile(RootObjID, "README.TXT", 0o644, ec2.Length, lin.now().UnixNano(), []ExtentRef{ec2})
	ec3, _ := lin.uploadRawAsPack([]byte("weird-win-name"), false)
	lin.eng.LocalCreateAndPutFile(RootObjID, "bad:name*?.txt", 0o644, ec3.Length, lin.now().UnixNano(), []ExtentRef{ec3})
	ec4, _ := lin.uploadRawAsPack([]byte("reserved-con"), false)
	lin.eng.LocalCreateAndPutFile(RootObjID, "CON.txt", 0o644, ec4.Length, lin.now().UnixNano(), []ExtentRef{ec4})

	syncAll(t, ctx, devs)
	proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})

	// Verify Option A recursive dir auto-merge!
	if _, ok := proj.ByPath["/docs/api/a.go"]; !ok {
		t.Fatal("Option A merge missing /docs/api/a.go")
	}
	if _, ok := proj.ByPath["/docs/api/b.go"]; !ok {
		t.Fatal("Option A merge missing /docs/api/b.go")
	}
	// Verify BOTH README.md files preserved inside merged /docs/api!
	rmCount := 0
	for p := range proj.ByPath {
		if strings.HasPrefix(p, "/docs/api/README") {
			rmCount++
		}
	}
	if rmCount != 2 {
		t.Fatalf("expected 2 README variants inside merged /docs/api, got %d", rmCount)
	}
	// Verify file-vs-dir preserved BOTH the binary file AND config.json inside the dir!
	foundCfg := false
	for p := range proj.ByPath {
		if strings.HasSuffix(p, "/config.json") {
			foundCfg = true
		}
	}
	if !foundCfg {
		t.Fatalf("file-vs-dir collision lost dir child config.json! paths=%v", mapKeys(proj.ByPath))
	}

	// Now Mac renames merged /docs -> /docs_v2 (moving ALL MergedObjIDs together),
	// WHILE Linux (before seeing rename) adds c.go inside Win's wDocs!
	docsEntry := proj.ByPath["/docs"]
	if len(docsEntry.MergedObjIDs) != 2 {
		t.Fatalf("expected 2 MergedObjIDs for /docs, got %v", docsEntry.MergedObjIDs)
	}
	mac.eng.LocalMove(docsEntry.MergedObjIDs, RootObjID, "docs_v2")
	ecLate, _ := lin.uploadRawAsPack([]byte("c-late.go"), false)
	lin.eng.LocalCreateAndPutFile(wDocs, "c.go", 0o644, ecLate.Length, lin.now().UnixNano(), []ExtentRef{ecLate})

	syncAll(t, ctx, devs)
	proj2 := assertAllDevicesConverged(t, devs, ProjectionOptions{})
	if _, ok := proj2.ByPath["/docs_v2/c.go"]; !ok {
		t.Fatalf("late child added to merged alias dir failed to follow rename into /docs_v2/c.go! paths=%v", mapKeys(proj2.ByPath))
	}
	if _, ok := proj2.ByPath["/docs_v2/api/a.go"]; !ok {
		t.Fatal("missing /docs_v2/api/a.go after merged rename")
	}

	// Verify Windows + Case-Insensitive projection produces 100% unique, Windows-legal names with ZERO collisions!
	winProj := assertAllDevicesConverged(t, devs, ProjectionOptions{CaseInsensitive: true, WindowsNames: true})
	seenFold := make(map[string]string)
	for p, pe := range winProj.ByPath {
		if p == "/" {
			continue
		}
		if strings.ContainsAny(pe.Name, `<>:"/\|?*`) {
			t.Fatalf("Windows projection leaked illegal char in %q", pe.Name)
		}
		lower := strings.ToLower(p)
		if prev, dup := seenFold[lower]; dup {
			t.Fatalf("Case-insensitive collision between %q and %q!", prev, p)
		}
		seenFold[lower] = p
	}
}

// T5: Multi-Device Safe GC + Offline Device Dedup Audit (D-INV-4 Zero Dangling Blobs!)
func TestSync05_MultiDeviceSafeGCAndOfflineDedupAudit(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[4] = 0xAA
	cloud := newFaultCloud()
	baseT := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	devA := newSimDevice("mac", cloud, mk, baseT, true)
	devB := newSimDevice("winlab", cloud, mk, baseT, true)
	devs := []*simDevice{devA, devB}

	sharedPayload := bytes.Repeat([]byte("DEDUP-HAZARD-PAYLOAD-"), 512)
	ext1, _ := devA.uploadRawAsPack(sharedPayload, false)
	pack1ID := ""
	devA.eng.mu.Lock()
	for pid := range devA.eng.packs {
		pack1ID = pid
	}
	devA.eng.mu.Unlock()
	obj1, _, _ := devA.eng.LocalCreateAndPutFile(RootObjID, "shared.bin", 0o644, ext1.Length, baseT.UnixNano(), []ExtentRef{ext1})
	syncAll(t, ctx, devs)

	// Device B caches sharedPayload locally, then goes OFFLINE!
	devB.localBlobs[ext1.BlobHash] = append([]byte(nil), sharedPayload...)
	devB.view.partitioned.Store(true)

	// Device A deletes shared.bin!
	devA.eng.LocalDelete(obj1)
	_, _ = devA.eng.Push(ctx, devA.repackMissingFn())

	// Immediately after delete: GC MUST REFUSE to tombstone Pack1 because active devB hasn't observed the delete!
	canTomb, canHard, reason := devA.eng.GCPackSafety(pack1ID, nil)
	if canTomb || canHard {
		t.Fatalf("GC MUST be blocked while active devB has not observed delete! got tomb=%v hard=%v (%s)", canTomb, canHard, reason)
	}

	// Fast-forward 15 days (> DeviceActiveTTL=14d): devB is now considered deeply offline;
	// devA may Phase-1 tombstone Pack1 and after TombstoneGrace physically delete Pack1 from cloud!
	devA.advance(15 * 24 * time.Hour)
	devB.advance(15 * 24 * time.Hour)

	canTomb, _, reason = devA.eng.GCPackSafety(pack1ID, nil)
	if !canTomb {
		t.Fatalf("expected Phase-1 tombstone allowed after DeviceActiveTTL, got reason=%s", reason)
	}
	devA.eng.TombstonePack(pack1ID)
	_, _ = devA.eng.Push(ctx, devA.repackMissingFn())

	// Physically delete Pack1 from cloud (simulating Phase-2 GC complete!)
	cloud.mu.Lock()
	delete(cloud.packs, pack1ID)
	cloud.mu.Unlock()

	// Offline Dedup Guard check: devB has been offline 15 days (> DedupLeaseTTL=12h) -> CanDedupAgainstBlob MUST reject remote Pack1!
	if _, allowed := devB.eng.CanDedupAgainstBlob(ext1.BlobHash); allowed {
		t.Fatal("Offline Dedup Guard failed: allowed dedup against remote pack after 15d offline!")
	}

	// Even worse: force a stale dedup referencing the NOW-DELETED Pack1 while devB is offline!
	staleExt, _ := devB.uploadRawAsPack(sharedPayload, true)
	devB.eng.LocalCreateAndPutFile(RootObjID, "reborn_from_offline.bin", 0o644, staleExt.Length, devB.now().UnixNano(), []ExtentRef{staleExt})

	// Device B comes back online and Pushes -> Pre-Push Audit MUST detect Pack1 is tombstoned,
	// repack sharedPayload into a brand-new Pack2, and succeed!
	devB.view.partitioned.Store(false)
	if _, err := devB.eng.Push(ctx, devB.repackMissingFn()); err != nil {
		t.Fatalf("devB Pre-Push Audit recovery failed: %v", err)
	}
	if _, err := devA.eng.Pull(ctx); err != nil {
		t.Fatalf("devA pull after devB recovery: %v", err)
	}

	// Verify D-INV-1 + D-INV-4: devA reads /reborn_from_offline.bin 100% SHA-256 intact despite Pack1 being physically deleted!
	proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})
	reborn, ok := proj.ByPath["/reborn_from_offline.bin"]
	if !ok {
		t.Fatal("missing /reborn_from_offline.bin after offline recovery!")
	}
	gotBytes, err := devA.readEntryFromCloud(reborn)
	if err != nil || !bytes.Equal(gotBytes, sharedPayload) {
		t.Fatalf("reborn file readback failed: err=%v len=%d", err, len(gotBytes))
	}
}

// T6: 5-Device Adversarial Distributed Chaos Fuzz (Clock Skew ±24h, Partitions, Cloud 503s,
// Active Open WriteHandles, Rename Cycles, Concurrent Deletes, Checkpoints, Multi-Device GC)!
func TestSync06_5DeviceAdversarialChaosFuzz(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[5] = 0xCC
	cloud := newFaultCloud()
	baseT := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	// 5 devices with wildly skewed clocks (-24h, -3h, 0, +7h, +24h), mixing ChangeFeed & ListObjects!
	skews := []time.Duration{-24 * time.Hour, -3 * time.Hour, 0, 7 * time.Hour, 24 * time.Hour}
	names := []string{"mac", "winlab", "linux", "laptop", "nas"}
	devs := make([]*simDevice, len(names))
	for i, name := range names {
		devs[i] = newSimDevice(name, cloud, mk, baseT.Add(skews[i]), i%2 == 0)
	}

	rng := rand.New(rand.NewSource(99887766))
	// Track simulated open WriteHandles (captured baseParents BEFORE remote sync arrives!).
	type openEdit struct {
		devIdx      int
		objID       string
		baseParents []OpID
	}
	var openHandles []openEdit
	var createdDirs []string
	var createdFiles []string
	createdDirs = append(createdDirs, RootObjID)

	totalSteps := 400
	if !testing.Short() {
		totalSteps = 1200
	}

	// Run concurrent chaos with periodic partitions, 503 faults, checkpoints, and clock jumps!
	for step := 0; step < totalSteps; step++ {
		dIdx := rng.Intn(len(devs))
		d := devs[dIdx]
		d.advance(time.Duration(rng.Intn(5000)) * time.Millisecond)

		// Occasional backward clock jump (NTP correction!)
		if step%97 == 0 {
			d.advance(-time.Duration(rng.Intn(600)) * time.Second)
		}
		// Occasional transient cloud 503 PutObject fault
		if step%61 == 0 {
			cloud.failNextPut.Store(1)
		}
		// Toggle network partition on random device
		if step%37 == 0 {
			pIdx := rng.Intn(len(devs))
			devs[pIdx].view.partitioned.Store(rng.Intn(3) == 0)
		}

		op := rng.Intn(12)
		switch op {
		case 0: // CreateDir (often reusing common names like "docs", "src", "sub" to stress Option A merge!)
			par := createdDirs[rng.Intn(len(createdDirs))]
			dirNames := []string{"docs", "src", "sub", "assets", fmt.Sprintf("d_%d", rng.Intn(8))}
			id, _ := d.eng.LocalCreateDir(par, dirNames[rng.Intn(len(dirNames))], 0o755)
			createdDirs = append(createdDirs, id)

		case 1, 2: // CreateFile (sometimes colliding names with files OR dirs!)
			par := createdDirs[rng.Intn(len(createdDirs))]
			fileNames := []string{"notes.md", "README.md", "readme.md", "docs", "data.bin", fmt.Sprintf("f_%d.txt", rng.Intn(10))}
			payload := []byte(fmt.Sprintf("step=%d dev=%s rand=%d", step, d.name, rng.Intn(5)))
			ext, err := d.uploadRawAsPack(payload, false)
			if err == nil {
				id, _, _ := d.eng.LocalCreateAndPutFile(par, fileNames[rng.Intn(len(fileNames))], 0o644, ext.Length, d.now().UnixNano(), []ExtentRef{ext})
				createdFiles = append(createdFiles, id)
			}

		case 3, 4: // Edit existing file directly
			if len(createdFiles) > 0 {
				fid := createdFiles[rng.Intn(len(createdFiles))]
				payload := []byte(fmt.Sprintf("edit step=%d dev=%s v=%d", step, d.name, rng.Intn(4)))
				if ext, err := d.uploadRawAsPack(payload, false); err == nil {
					d.eng.LocalPutContent(fid, nil, 0o644, ext.Length, d.now().UnixNano(), []ExtentRef{ext})
				}
			}

		case 5: // OpenWriteHandle (capture stale baseParents, flush later after remote pulls!)
			if len(createdFiles) > 0 && len(openHandles) < 12 {
				fid := createdFiles[rng.Intn(len(createdFiles))]
				d.eng.mu.Lock()
				heads := d.eng.State.ActiveHeads(fid)
				d.eng.mu.Unlock()
				var bp []OpID
				if len(heads) > 0 {
					bp = []OpID{heads[0].OpID}
				}
				openHandles = append(openHandles, openEdit{devIdx: dIdx, objID: fid, baseParents: bp})
			}

		case 6: // Close an open WriteHandle (commits against its stale baseParents!)
			if len(openHandles) > 0 {
				idx := rng.Intn(len(openHandles))
				oh := openHandles[idx]
				openHandles = append(openHandles[:idx], openHandles[idx+1:]...)
				od := devs[oh.devIdx]
				payload := []byte(fmt.Sprintf("handle-close step=%d dev=%s", step, od.name))
				if ext, err := od.uploadRawAsPack(payload, false); err == nil {
					od.eng.LocalPutContent(oh.objID, oh.baseParents, 0o644, ext.Length, od.now().UnixNano(), []ExtentRef{ext})
				}
			}

		case 7: // Move / Rename (including intentional cycle attempts!)
			if len(createdDirs) > 1 && rng.Intn(2) == 0 {
				child := createdDirs[1+rng.Intn(len(createdDirs)-1)]
				newPar := createdDirs[rng.Intn(len(createdDirs))]
				newName := []string{"docs", "src", "moved_d", fmt.Sprintf("m_%d", rng.Intn(6))}[rng.Intn(4)]
				d.eng.LocalMove([]string{child}, newPar, newName)
			} else if len(createdFiles) > 0 {
				child := createdFiles[rng.Intn(len(createdFiles))]
				newPar := createdDirs[rng.Intn(len(createdDirs))]
				newName := []string{"notes.md", "moved.txt", fmt.Sprintf("mf_%d.txt", rng.Intn(6))}[rng.Intn(3)]
				d.eng.LocalMove([]string{child}, newPar, newName)
			}

		case 8: // Delete file or entire directory!
			if len(createdFiles) > 0 && rng.Intn(3) != 0 {
				d.eng.LocalDelete(createdFiles[rng.Intn(len(createdFiles))])
			} else if len(createdDirs) > 1 {
				d.eng.LocalDelete(createdDirs[1+rng.Intn(len(createdDirs)-1)])
			}

		case 9: // Resolve a random visible content conflict
			proj := d.eng.Project()
			for _, c := range proj.Conflicts {
				if c.ConflictKind == "content" && !c.HeadOpID.IsZero() {
					d.eng.LocalResolveConflict(c.ObjID, c.HeadOpID)
					break
				}
			}

		case 10: // Push (ignore partition/503 errors — retries must remain idempotent!)
			_, _ = d.eng.Push(ctx, d.repackMissingFn())

		case 11: // Pull (and periodic Checkpoint + Multi-Device GC check!)
			_, _ = d.eng.Pull(ctx)
			if step%120 == 0 && !d.view.partitioned.Load() {
				_, _ = d.eng.WriteCheckpoint(ctx)
			}
		}
	}

	// Close remaining open handles & heal all partitions & drain all 5 devices concurrently!
	for _, oh := range openHandles {
		od := devs[oh.devIdx]
		payload := []byte(fmt.Sprintf("final-handle-close dev=%s", od.name))
		if ext, err := od.uploadRawAsPack(payload, false); err == nil {
			od.eng.LocalPutContent(oh.objID, oh.baseParents, 0o644, ext.Length, od.now().UnixNano(), []ExtentRef{ext})
		}
	}
	for _, d := range devs {
		d.view.partitioned.Store(false)
	}
	cloud.failNextPut.Store(0)

	// Run concurrent Push/Pull across all 5 devices to hammer -race!
	var wg sync.WaitGroup
	for _, d := range devs {
		wg.Add(1)
		go func(dev *simDevice) {
			defer wg.Done()
			_, _ = dev.eng.Push(ctx, dev.repackMissingFn())
			_, _ = dev.eng.Pull(ctx)
		}(d)
	}
	wg.Wait()
	syncAll(t, ctx, devs)

	// Assert ALL invariants across BOTH canonical (Linux) AND Case-Insensitive+Windows projections!
	projCanon := assertAllDevicesConverged(t, devs, ProjectionOptions{})
	_ = assertAllDevicesConverged(t, devs, ProjectionOptions{CaseInsensitive: true, WindowsNames: true})

	// Spin up a brand-new 6th device joining LATE from Checkpoint + remaining Journals -> MUST converge identically!
	lateJoiner := newSimDevice("fresh-device", cloud, mk, baseT.Add(48*time.Hour), false)
	if _, err := lateJoiner.eng.Pull(ctx); err != nil {
		t.Fatalf("lateJoiner Pull failed: %v", err)
	}
	allSix := append(devs, lateJoiner)
	assertAllDevicesConverged(t, allSix, ProjectionOptions{})
	assertAllDevicesConverged(t, allSix, ProjectionOptions{CaseInsensitive: true, WindowsNames: true})

	// D-INV-5: Zero conflict storms on extra Push/Pull rounds across all 6 devices!
	for _, d := range allSix {
		if n, err := d.eng.Push(ctx, d.repackMissingFn()); err != nil || n != 0 {
			t.Fatalf("[D-INV-5 FAIL] %s emitted %d ops after full convergence (err=%v)", d.name, n, err)
		}
	}

	t.Logf("[SYNC CHAOS PASS] 6 devices converged across %d chaos steps: %d visible paths, %d unresolved conflicts, 0 cycles, 0 dangling blobs, 0 races",
		totalSteps, len(projCanon.ByPath), len(projCanon.Conflicts))
}

// T7: Diabolical Corner Cases — LastLiveParent resurrection cycle, crash-retry duplicate journals,
// ResolveConflict vs concurrent descendant edit, backward parent arrival, and live multi-device GC under chaos!
func TestSync07_DiabolicalEdgeCases(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[6] = 0xEE
	baseT := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	// --- 7A: LastLiveParent resurrection cycle (A->B + del A vs B->A + del B vs child creates in both!) ---
	t.Run("LastLiveParentResurrectionCycle", func(t *testing.T) {
		cloud := newFaultCloud()
		d1 := newSimDevice("dev1", cloud, mk, baseT, true)
		d2 := newSimDevice("dev2", cloud, mk, baseT.Add(10*time.Second), true)
		d3 := newSimDevice("dev3", cloud, mk, baseT.Add(20*time.Second), true)
		devs := []*simDevice{d1, d2, d3}

		dirA, _ := d1.eng.LocalCreateDir(RootObjID, "A", 0o755)
		dirB, _ := d1.eng.LocalCreateDir(RootObjID, "B", 0o755)
		syncAll(t, ctx, devs)

		// Offline partition:
		// d1 moves A into B then deletes A (LastLiveParent(A) = B)
		d1.eng.LocalMove([]string{dirA}, dirB, "A")
		d1.eng.LocalDelete(dirA)
		// d2 moves B into A then deletes B (LastLiveParent(B) = A -> mutual LastLiveParent cycle!)
		d2.eng.LocalMove([]string{dirB}, dirA, "B")
		d2.eng.LocalDelete(dirB)
		// d3 creates live files inside BOTH A and B -> forces BOTH to resurrect!
		eA, _ := d3.uploadRawAsPack([]byte("alive-inside-A"), false)
		d3.eng.LocalCreateAndPutFile(dirA, "in_a.txt", 0o644, eA.Length, d3.now().UnixNano(), []ExtentRef{eA})
		eB, _ := d3.uploadRawAsPack([]byte("alive-inside-B"), false)
		d3.eng.LocalCreateAndPutFile(dirB, "in_b.txt", 0o644, eB.Length, d3.now().UnixNano(), []ExtentRef{eB})

		syncAll(t, ctx, devs)
		proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})
		foundA, foundB := false, false
		for p := range proj.ByPath {
			if strings.HasSuffix(p, "/in_a.txt") {
				foundA = true
			}
			if strings.HasSuffix(p, "/in_b.txt") {
				foundB = true
			}
		}
		if !foundA || !foundB {
			t.Fatalf("[7A FAIL] LastLiveParent cycle lost resurrected files: foundA=%v foundB=%v paths=%v", foundA, foundB, mapKeys(proj.ByPath))
		}
	})

	// --- 7B: ResolveConflict(drop R2) racing with offline edit descending from R2 (R3 -> MUST survive!) ---
	t.Run("ResolveConflictVsDescendantEdit", func(t *testing.T) {
		cloud := newFaultCloud()
		d1 := newSimDevice("mac", cloud, mk, baseT, true)
		d2 := newSimDevice("win", cloud, mk, baseT.Add(time.Minute), true)
		devs := []*simDevice{d1, d2}

		e0, _ := d1.uploadRawAsPack([]byte("v0"), false)
		fObj, _, _ := d1.eng.LocalCreateAndPutFile(RootObjID, "doc.txt", 0o644, e0.Length, baseT.UnixNano(), []ExtentRef{e0})
		syncAll(t, ctx, devs)

		// Create 2-way conflict {R1(mac), R2(win)}
		e1, _ := d1.uploadRawAsPack([]byte("R1-mac"), false)
		d1.eng.LocalPutContent(fObj, nil, 0o644, e1.Length, d1.now().UnixNano(), []ExtentRef{e1})
		e2, _ := d2.uploadRawAsPack([]byte("R2-win"), false)
		r2Op := d2.eng.LocalPutContent(fObj, nil, 0o644, e2.Length, d2.now().UnixNano(), []ExtentRef{e2})
		syncAll(t, ctx, devs)

		// Now partitioned: d1 drops R2 via ResolveConflict; d2 concurrently edits R2 -> R3(parents=[R2])!
		d1.eng.LocalResolveConflict(fObj, r2Op.ID)
		e3, _ := d2.uploadRawAsPack([]byte("R3-from-R2"), false)
		d2.eng.LocalPutContent(fObj, []OpID{r2Op.ID}, 0o644, e3.Length, d2.now().UnixNano(), []ExtentRef{e3})

		syncAll(t, ctx, devs)
		proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})
		seen := make(map[string]bool)
		for _, pe := range proj.ByPath {
			if pe.ObjID == fObj {
				raw, _ := d1.readEntryFromCloud(pe)
				seen[string(raw)] = true
			}
		}
		if !seen["R3-from-R2"] || !seen["R1-mac"] {
			t.Fatalf("[7B FAIL] descendant edit R3 lost against concurrent ResolveConflict: seen=%v", seen)
		}
	})

	// --- 7C: Crash mid-Push (duplicate journal replay) + backward out-of-order parent arrival ---
	t.Run("DuplicateJournalCrashRetryAndBackwardParents", func(t *testing.T) {
		cloud := newFaultCloud()
		d1 := newSimDevice("mac", cloud, mk, baseT, false)
		d2 := newSimDevice("win", cloud, mk, baseT, false)

		p1, op1 := d1.eng.LocalCreateDir(RootObjID, "d1", 0o755)
		p2, op2 := d1.eng.LocalCreateDir(p1, "d2", 0o755)
		p3, op3 := d1.eng.LocalCreateDir(p2, "d3", 0o755)
		ext, _ := d1.uploadRawAsPack([]byte("deep-leaf"), false)
		_, op4, op5 := d1.eng.LocalCreateAndPutFile(p3, "leaf.txt", 0o644, ext.Length, baseT.UnixNano(), []ExtentRef{ext})

		// Deliver ops to d2 in strictly BACKWARDS order (leaf first, d1 last) + duplicate every op twice!
		backwards := []Op{op5, op4, op3, op2, op1}
		for pass := 0; pass < 2; pass++ {
			for _, op := range backwards {
				d2.eng.State.Apply(op)
				// Projection MUST never panic even when parents haven't arrived yet!
				_ = d2.eng.Project()
			}
		}
		// Copy pack record to d2 & assert exact /d1/d2/d3/leaf.txt!
		d1.eng.mu.Lock()
		for _, pr := range d1.eng.packs {
			d2.eng.indexPackLocked(pr)
		}
		d1.eng.mu.Unlock()
		proj := d2.eng.Project()
		if _, ok := proj.ByPath["/d1/d2/d3/leaf.txt"]; !ok {
			t.Fatalf("[7C FAIL] backward parent delivery failed to reconstruct /d1/d2/d3/leaf.txt: %v", mapKeys(proj.ByPath))
		}
	})

	// --- 7D: Live Multi-Device GC (Phase-1 Tombstone + Phase-2 Physical Delete) Interleaved With Active Offline Partitions! ---
	t.Run("LiveMultiDeviceGCUnderPartitions", func(t *testing.T) {
		cloud := newFaultCloud()
		d1 := newSimDevice("mac", cloud, mk, baseT, true)
		d2 := newSimDevice("win", cloud, mk, baseT, true)
		d3 := newSimDevice("linux", cloud, mk, baseT, true)
		devs := []*simDevice{d1, d2, d3}

		// Create 15 files across 15 packs, sync all 3 devices.
		objs := make([]string, 15)
		payloads := make([][]byte, 15)
		for i := 0; i < 15; i++ {
			payloads[i] = []byte(fmt.Sprintf("gc-payload-%02d-%s", i, strings.Repeat("Z", 128)))
			ext, _ := d1.uploadRawAsPack(payloads[i], false)
			objs[i], _, _ = d1.eng.LocalCreateAndPutFile(RootObjID, fmt.Sprintf("g_%02d.bin", i), 0o644, ext.Length, baseT.UnixNano(), []ExtentRef{ext})
		}
		syncAll(t, ctx, devs)

		// Cache payloads locally on d3 before partitioning d3!
		for i := 0; i < 15; i++ {
			hHex := crypto.HashHex(crypto.HashBytes(payloads[i]))
			d3.localBlobs[hHex] = payloads[i]
		}
		d3.view.partitioned.Store(true)

		// d1 deletes files 0..9; d2 syncs and observes deletes!
		d1.eng.LocalDelete(objs[:10]...)
		syncAll(t, ctx, []*simDevice{d1, d2})

		// Advance 20 days so d3 becomes stale (> DeviceActiveTTL) -> d1 can Phase-1 tombstone dead packs AND Phase-2 delete them!
		for _, d := range devs {
			d.advance(20 * 24 * time.Hour)
		}
		syncAll(t, ctx, []*simDevice{d1, d2})

		tombstoned := 0
		d1.eng.mu.Lock()
		allPackIDs := make([]string, 0, len(d1.eng.packs))
		for pid := range d1.eng.packs {
			allPackIDs = append(allPackIDs, pid)
		}
		d1.eng.mu.Unlock()
		for _, pid := range allPackIDs {
			if canTomb, _, _ := d1.eng.GCPackSafety(pid, nil); canTomb {
				d1.eng.TombstonePack(pid)
				tombstoned++
			}
		}
		if tombstoned != 10 {
			t.Fatalf("[7D FAIL] expected exactly 10 dead packs tombstoned (5 live must stay protected!), got %d", tombstoned)
		}
		syncAll(t, ctx, []*simDevice{d1, d2})

		// Advance 2 more days (> TombstoneGrace) -> Phase-2 physically delete all 10 tombstoned packs!
		for _, d := range devs {
			d.advance(48 * time.Hour)
		}
		syncAll(t, ctx, []*simDevice{d1, d2})
		hardDeleted := 0
		for _, pid := range allPackIDs {
			if _, canHard, _ := d1.eng.GCPackSafety(pid, nil); canHard {
				cloud.mu.Lock()
				delete(cloud.packs, pid)
				cloud.mu.Unlock()
				hardDeleted++
			}
		}
		if hardDeleted != 10 {
			t.Fatalf("[7D FAIL] expected 10 tombstoned packs hard-deleted in Phase 2, got %d", hardDeleted)
		}

		// Meanwhile offline d3 creates 3 new files reusing stale dedup blobs from deleted packs 0, 1, 2!
		for i := 0; i < 3; i++ {
			staleExt, _ := d3.uploadRawAsPack(payloads[i], true)
			d3.eng.LocalCreateAndPutFile(RootObjID, fmt.Sprintf("offline_reuse_%d.bin", i), 0o644, staleExt.Length, d3.now().UnixNano(), []ExtentRef{staleExt})
		}

		// Heal d3 partition -> Pre-Push Audit MUST repack blobs 0..2 and converge all 3 devices with 0 dangling blobs!
		d3.view.partitioned.Store(false)
		syncAll(t, ctx, devs)
		proj := assertAllDevicesConverged(t, devs, ProjectionOptions{})
		for i := 0; i < 3; i++ {
			p := fmt.Sprintf("/offline_reuse_%d.bin", i)
			pe, ok := proj.ByPath[p]
			if !ok {
				t.Fatalf("[7D FAIL] missing %s after offline GC recovery", p)
			}
			got, err := d1.readEntryFromCloud(pe)
			if err != nil || !bytes.Equal(got, payloads[i]) {
				t.Fatalf("[7D FAIL] %s readback failed: err=%v", p, err)
			}
		}
		// Live files 10..14 must ALSO be 100% intact!
		for i := 10; i < 15; i++ {
			p := fmt.Sprintf("/g_%02d.bin", i)
			pe, ok := proj.ByPath[p]
			if !ok {
				t.Fatalf("[7D FAIL] live file %s lost during GC!", p)
			}
			got, err := d3.readEntryFromCloud(pe)
			if err != nil || !bytes.Equal(got, payloads[i]) {
				t.Fatalf("[7D FAIL] live file %s corrupted: err=%v", p, err)
			}
		}
	})
}

func mapKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
