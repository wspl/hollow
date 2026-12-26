package hsync

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
)

const (
	RootObjID  = "00000000000000000000000000000001"
	TrashObjID = "00000000000000000000000000000002"
)

type OpType string

const (
	OpMove            OpType = "move"             // Create, Rename, Move, or Delete (ParentObjID == TrashObjID)
	OpPutContent      OpType = "put_content"      // Causal file/symlink revision
	OpResolveConflict OpType = "resolve_conflict" // Drops/supersedes a specific concurrent conflict head
	OpChmod           OpType = "chmod"            // HLC-LWW mode/mtime attribute update
	OpPackTombstone   OpType = "pack_tombstone"   // Multi-device GC tombstone declaration for a pack
)

// ExtentRef is the immutable wire representation of a file chunk extent: Length bytes of a blob,
// from BlobOffset on. Only backups refer to parts of blobs.
type ExtentRef struct {
	FileOffset int64  `json:"o"`
	Length     int64  `json:"l"`
	BlobHash   string `json:"h"`
	BlobOffset int64  `json:"b,omitempty"`
}

// ContentFingerprint computes a deterministic content fingerprint across extents/size/symlink target.
// Two concurrent writes with identical fingerprints auto-collapse with zero conflict copies.
func ContentFingerprint(kind meta.InodeKind, size int64, target string, extents []ExtentRef) string {
	h := sha256.New()
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(kind))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(size))
	h.Write(buf[:])
	if kind == meta.KindSymlink {
		h.Write([]byte(target))
	} else {
		for _, e := range extents {
			binary.LittleEndian.PutUint64(buf[0:8], uint64(e.FileOffset))
			binary.LittleEndian.PutUint64(buf[8:16], uint64(e.Length))
			h.Write(buf[:])
			h.Write([]byte(e.BlobHash))
			h.Write([]byte{0})
			if e.BlobOffset != 0 {
				binary.LittleEndian.PutUint64(buf[0:8], uint64(e.BlobOffset))
				h.Write(buf[:8])
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Op is a single replicated CRDT operation stored in an encrypted device journal.
type Op struct {
	ID   OpID   `json:"id"`
	HLC  HLC    `json:"hlc"`
	Type OpType `json:"type"`

	ObjID string `json:"obj,omitempty"`

	// OpMove fields
	ParentObjID string         `json:"parent,omitempty"`
	Name        string         `json:"name,omitempty"`
	Kind        meta.InodeKind `json:"kind,omitempty"`
	Mode        uint32         `json:"mode,omitempty"`
	Target      string         `json:"target,omitempty"`
	CausalVV    VersionVector  `json:"vv,omitempty"`       // causal context when deleting (ParentObjID == TrashObjID)
	Undelete    bool           `json:"undelete,omitempty"` // only takes the object out of the trash, see Engine.KeepParents

	// OpPutContent fields
	Parents     []OpID      `json:"parents,omitempty"`
	Size        int64       `json:"size,omitempty"`
	MtimeNS     int64       `json:"mtime,omitempty"`
	ContentHash string      `json:"chash,omitempty"`
	Extents     []ExtentRef `json:"extents,omitempty"`

	// OpResolveConflict fields
	DropRev OpID `json:"drop_rev,omitempty"`

	// OpPackTombstone fields
	PackID string `json:"pack_id,omitempty"`
}

// FileRevision is one immutable node in a file's causal Multi-Value Register (DAG).
type FileRevision struct {
	OpID        OpID           `json:"op_id"`
	HLC         HLC            `json:"hlc"`
	Parents     []OpID         `json:"parents,omitempty"`
	Kind        meta.InodeKind `json:"kind"`
	Mode        uint32         `json:"mode"`
	Size        int64          `json:"size"`
	MtimeNS     int64          `json:"mtime"`
	Target      string         `json:"target,omitempty"`
	ContentHash string         `json:"chash"`
	Extents     []ExtentRef    `json:"extents,omitempty"`
}

// nodeTreeState is the Kleppmann Move-Tree state for one ObjID.
type nodeTreeState struct {
	ObjID          string
	Kind           meta.InodeKind
	ParentObjID    string
	Name           string
	Mode           uint32
	Target         string
	CreateHLC      HLC
	CreateOpID     OpID
	LastMoveOpID   OpID
	LastLiveParent string
	LastLiveName   string
	LastLiveMoveID OpID
	PlacedHLC      HLC // of LastLiveMoveID
	UndeleteID     OpID
	DeleteVV       VersionVector
}

func (n nodeTreeState) clone() nodeTreeState {
	cp := n
	if n.DeleteVV != nil {
		cp.DeleteVV = n.DeleteVV.Clone()
	}
	return cp
}

// moveLogEntry is a move and what was there before. There is at least one for every file, so they are small.
type moveLogEntry struct {
	op      moveOp
	prior   *nodeTreeState // nil if it is what created the object
	applied bool           // false if skipped due to cycle prevention
}

// moveOp has the fields of Op that an OpMove uses.
type moveOp struct {
	ID          OpID
	HLC         HLC
	ObjID       string
	ParentObjID string
	Name        string
	Target      string
	CausalVV    VersionVector
	Kind        meta.InodeKind
	Mode        uint32
	Undelete    bool
}

func moveOpOf(op Op) moveOp {
	return moveOp{ID: op.ID, HLC: op.HLC, ObjID: op.ObjID, ParentObjID: op.ParentObjID, Name: op.Name, Target: op.Target,
		CausalVV: op.CausalVV, Kind: op.Kind, Mode: op.Mode, Undelete: op.Undelete}
}

func (m *moveOp) full() Op {
	return Op{ID: m.ID, HLC: m.HLC, Type: OpMove, ObjID: m.ObjID, ParentObjID: m.ParentObjID, Name: m.Name, Target: m.Target,
		CausalVV: m.CausalVV, Kind: m.Kind, Mode: m.Mode, Undelete: m.Undelete}
}

// revisions are the versions of a file, in the order of their IDs. Nearly all files have one.
type revisions []FileRevision

func (rs revisions) find(id OpID) (int, bool) {
	return slices.BinarySearchFunc(rs, id, func(r FileRevision, id OpID) int { return r.OpID.Compare(id) })
}

func (rs revisions) get(id OpID) (FileRevision, bool) {
	if i, ok := rs.find(id); ok {
		return rs[i], true
	}
	return FileRevision{}, false
}

// with returns them with another version, which can take the place of an older one. What rs has does not
// change: a checkpoint may be writing it.
func (rs revisions) with(r FileRevision) revisions {
	i, ok := rs.find(r.OpID)
	switch {
	case ok:
		rs = slices.Clone(rs)
		rs[i] = r
		return rs
	case len(rs) == 0:
		return revisions{r}
	case i == len(rs):
		return append(rs, r)
	}
	return slices.Concat(rs[:i], revisions{r}, rs[i:])
}

type attrLWW struct {
	Mode    uint32
	MtimeNS int64
	HLC     HLC
}

type packTombstone struct {
	PackID   string
	HLC      HLC
	OpID     OpID
	CausalVV VersionVector
}

// CRDTState is a pure, deterministic, order-independent replicated filesystem state.
// Applying the same set of Ops in ANY order produces the exact same CRDTState and Projection.
type CRDTState struct {
	SeenOps        map[OpID]bool
	VV             VersionVector
	Nodes          map[string]nodeTreeState
	MoveLog        []moveLogEntry // strictly ordered by op.HLC ascending
	Revs           map[string]revisions
	DroppedRevs    map[string]map[OpID]bool // tombstoned conflict heads via OpResolveConflict
	Attrs          map[string]attrLWW
	PackTombstones map[string]packTombstone

	version      uint64 // grows with every change; persistence compares it
	filesVersion uint64 // the same without changes that are only about packs; projections compare it

	sameHash func(string) string // returns an equal string that is in memory already, if there is one
}

func NewCRDTState() *CRDTState {
	s := &CRDTState{
		SeenOps:        make(map[OpID]bool),
		VV:             NewVersionVector(),
		Nodes:          make(map[string]nodeTreeState),
		Revs:           make(map[string]revisions),
		DroppedRevs:    make(map[string]map[OpID]bool),
		Attrs:          make(map[string]attrLWW),
		PackTombstones: make(map[string]packTombstone),
	}
	s.Nodes[RootObjID] = nodeTreeState{
		ObjID:       RootObjID,
		Kind:        meta.KindDir,
		Mode:        0o755,
		ParentObjID: "",
	}
	s.Nodes[TrashObjID] = nodeTreeState{
		ObjID:       TrashObjID,
		Kind:        meta.KindDir,
		Mode:        0o700,
		ParentObjID: "",
	}
	return s
}

// Apply applies a single CRDT op idempotently. Returns true if the op was newly applied.
func (s *CRDTState) Apply(op Op) bool {
	if op.ID.IsZero() {
		return false
	}
	if s.SeenOps[op.ID] {
		return false
	}
	s.SeenOps[op.ID] = true
	s.VV.Record(op.ID)
	s.version++
	if op.Type != OpPackTombstone {
		s.filesVersion++
	}

	switch op.Type {
	case OpMove:
		s.applyMove(op)
	case OpPutContent:
		s.applyPutContent(op)
	case OpResolveConflict:
		s.applyResolveConflict(op)
	case OpChmod:
		s.applyChmod(op)
	case OpPackTombstone:
		s.applyPackTombstone(op)
	}
	return true
}

func (s *CRDTState) applyMove(op Op) {
	if op.ObjID == "" || op.ObjID == RootObjID || op.ObjID == TrashObjID {
		return
	}
	// Find insertion point in MoveLog (strictly ordered by HLC, tie-break OpID).
	idx := sort.Search(len(s.MoveLog), func(i int) bool {
		c := s.MoveLog[i].op.HLC.Compare(op.HLC)
		if c != 0 {
			return c > 0
		}
		return s.MoveLog[i].op.ID.Compare(op.ID) > 0
	})

	// Undo tail [idx:] in reverse order.
	tailCount := len(s.MoveLog) - idx
	tailOps := make([]moveOp, tailCount)
	for i := len(s.MoveLog) - 1; i >= idx; i-- {
		ent := s.MoveLog[i]
		tailOps[i-idx] = ent.op
		s.undoMoveEntry(ent)
	}
	s.MoveLog = s.MoveLog[:idx]

	// Apply new op, then redo tailOps in exact HLC order.
	s.MoveLog = append(s.MoveLog, s.doMoveOp(moveOpOf(op)))
	for _, top := range tailOps {
		s.MoveLog = append(s.MoveLog, s.doMoveOp(top))
	}
}

func (s *CRDTState) undoMoveEntry(ent moveLogEntry) {
	if !ent.applied {
		return
	}
	if ent.prior != nil {
		s.Nodes[ent.op.ObjID] = ent.prior.clone()
	} else {
		delete(s.Nodes, ent.op.ObjID)
	}
}

// isAncestor returns true if potentialAnc == target or potentialAnc is an ancestor of target
// in the current Kleppmann tree.
func (s *CRDTState) isAncestor(potentialAnc, target string) bool {
	cur := target
	for steps := 0; cur != "" && steps <= len(s.Nodes)+2; steps++ {
		if cur == potentialAnc {
			return true
		}
		n, ok := s.Nodes[cur]
		if !ok {
			return false
		}
		cur = n.ParentObjID
	}
	return false
}

func (s *CRDTState) doMoveOp(op moveOp) moveLogEntry {
	prior, hadPrior := s.Nodes[op.ObjID]
	ent := moveLogEntry{op: op}
	if hadPrior {
		was := prior.clone()
		ent.prior = &was
	}

	if op.Undelete {
		if !hadPrior {
			return ent
		}
		next := prior.clone()
		next.UndeleteID = op.ID
		if prior.ParentObjID == TrashObjID && !s.isAncestor(op.ObjID, prior.LastLiveParent) {
			next.ParentObjID, next.Name, next.LastMoveOpID, next.DeleteVV = prior.LastLiveParent, prior.LastLiveName, op.ID, nil
		}
		s.Nodes[op.ObjID] = next
		ent.applied = true
		return ent
	}

	// Cycle check (Kleppmann Theorem): if moving child under itself or one of its descendants,
	// skip as a deterministic NO-OP.
	if op.ParentObjID != TrashObjID && s.isAncestor(op.ObjID, op.ParentObjID) {
		ent.applied = false
		return ent
	}

	var next nodeTreeState
	if hadPrior {
		next = prior.clone()
	} else {
		next = nodeTreeState{
			ObjID:      op.ObjID,
			Kind:       op.Kind,
			Mode:       op.Mode,
			Target:     op.Target,
			CreateHLC:  op.HLC,
			CreateOpID: op.ID,
		}
	}
	if next.Kind == 0 && op.Kind != 0 {
		next.Kind = op.Kind
	}
	if next.Mode == 0 && op.Mode != 0 {
		next.Mode = op.Mode
	}
	if op.Target != "" {
		next.Target = op.Target
	}
	if next.CreateHLC.IsZero() || op.HLC.Compare(next.CreateHLC) < 0 {
		next.CreateHLC = op.HLC
		next.CreateOpID = op.ID
	}

	next.ParentObjID = op.ParentObjID
	next.LastMoveOpID = op.ID

	if op.ParentObjID == TrashObjID {
		// Delete move: preserve LastLiveParent & LastLiveName for causal resurrection!
		if op.CausalVV != nil {
			next.DeleteVV = op.CausalVV.Clone()
		} else {
			next.DeleteVV = NewVersionVector()
		}
		next.DeleteVV.Record(op.ID)
	} else {
		next.Name = op.Name
		next.LastLiveParent = op.ParentObjID
		next.LastLiveName = op.Name
		next.LastLiveMoveID = op.ID
		next.PlacedHLC = op.HLC
		next.DeleteVV = nil
	}

	s.Nodes[op.ObjID] = next
	ent.applied = true
	return ent
}

func (s *CRDTState) applyPutContent(op Op) {
	if op.ObjID == "" {
		return
	}
	chash := op.ContentHash
	if chash == "" {
		chash = ContentFingerprint(op.Kind, op.Size, op.Target, op.Extents)
	}
	parents := make([]OpID, len(op.Parents))
	copy(parents, op.Parents)
	s.addRev(op.ObjID, FileRevision{
		OpID:        op.ID,
		HLC:         op.HLC,
		Parents:     parents,
		Kind:        op.Kind,
		Mode:        op.Mode,
		Size:        op.Size,
		MtimeNS:     op.MtimeNS,
		Target:      op.Target,
		ContentHash: chash,
		Extents:     op.Extents,
	})
}

// addRev adds a version of a file. It copies the extents, without the room for more that they may have.
func (s *CRDTState) addRev(objID string, r FileRevision) {
	exts := make([]ExtentRef, len(r.Extents))
	copy(exts, r.Extents)
	if s.sameHash != nil {
		for i := range exts {
			exts[i].BlobHash = s.sameHash(exts[i].BlobHash)
		}
	}
	r.Extents = exts
	s.Revs[objID] = s.Revs[objID].with(r)
}

func (s *CRDTState) applyResolveConflict(op Op) {
	if op.ObjID == "" || op.DropRev.IsZero() {
		return
	}
	dm, ok := s.DroppedRevs[op.ObjID]
	if !ok {
		dm = make(map[OpID]bool)
		s.DroppedRevs[op.ObjID] = dm
	}
	dm[op.DropRev] = true
}

func (s *CRDTState) applyChmod(op Op) {
	if op.ObjID == "" {
		return
	}
	cur, ok := s.Attrs[op.ObjID]
	if !ok || op.HLC.Compare(cur.HLC) > 0 {
		s.Attrs[op.ObjID] = attrLWW{
			Mode:    op.Mode,
			MtimeNS: op.MtimeNS,
			HLC:     op.HLC,
		}
	}
}

func (s *CRDTState) applyPackTombstone(op Op) {
	if op.PackID == "" {
		return
	}
	cur, ok := s.PackTombstones[op.PackID]
	if !ok || op.HLC.Compare(cur.HLC) > 0 {
		var vv VersionVector
		if op.CausalVV != nil {
			vv = op.CausalVV.Clone()
		}
		s.PackTombstones[op.PackID] = packTombstone{
			PackID:   op.PackID,
			HLC:      op.HLC,
			OpID:     op.ID,
			CausalVV: vv,
		}
	}
}

// ActiveHeads returns all maximal (un-superseded, un-dropped) causal revisions of objID,
// ordered from highest priority (winner first) to lowest, with identical content collapsed.
func (s *CRDTState) ActiveHeads(objID string) []FileRevision {
	rawHeads := s.heads(objID)
	if len(rawHeads) < 2 {
		return rawHeads
	}
	seenContent := make(map[string]bool, len(rawHeads))
	heads := make([]FileRevision, 0, len(rawHeads))
	for _, r := range rawHeads {
		if seenContent[r.ContentHash] {
			continue
		}
		seenContent[r.ContentHash] = true
		heads = append(heads, r)
	}
	return heads
}

// heads is ActiveHeads with every revision that has the same content as another one.
func (s *CRDTState) heads(objID string) []FileRevision {
	rm := s.Revs[objID]
	switch len(rm) {
	case 0:
		return nil
	case 1: // even if it was dropped: there has to be one
		return []FileRevision{rm[0]}
	}
	dropped := s.DroppedRevs[objID]

	// Compute ancestor set of all revisions via BFS/DFS so transitive superseding works cleanly.
	superseded := make(map[OpID]bool, len(rm))
	var markAnc func(id OpID)
	markAnc = func(id OpID) {
		rev, ok := rm.get(id)
		if !ok {
			return
		}
		for _, p := range rev.Parents {
			if !superseded[p] {
				superseded[p] = true
				markAnc(p)
			}
		}
	}
	// Those of dropped ones are superseded as well, or an older version would take the place of the one
	// that was dropped.
	for _, rev := range rm {
		markAnc(rev.OpID)
	}

	var rawHeads []FileRevision
	for _, rev := range rm {
		if dropped[rev.OpID] || superseded[rev.OpID] {
			continue
		}
		rawHeads = append(rawHeads, rev)
	}
	if len(rawHeads) == 0 { // two devices have dropped the version of each other
		for _, rev := range rm {
			if !superseded[rev.OpID] {
				rawHeads = append(rawHeads, rev)
			}
		}
	}
	// Deterministic winner order: highest (HLC, OpID) first.
	sort.Slice(rawHeads, func(i, j int) bool {
		if c := rawHeads[i].HLC.Compare(rawHeads[j].HLC); c != 0 {
			return c > 0
		}
		return rawHeads[i].OpID.Compare(rawHeads[j].OpID) > 0
	})

	return rawHeads
}

// ProjectionOptions controls OS-specific filename disambiguation during projection.
type ProjectionOptions struct {
	CaseInsensitive bool // macOS APFS / Windows NTFS case-collision disambiguation
	WindowsNames    bool // Escape Windows-illegal chars (: * ? < > | " \) & reserved names (CON/NUL/...)
}

// ProjectedEntry is one visible POSIX file, directory, symlink, or deterministic conflict copy.
type ProjectedEntry struct {
	Path           string         // canonical POSIX path starting with "/"
	Name           string         // basename in parent directory
	Kind           meta.InodeKind // KindFile, KindDir, KindSymlink
	ObjID          string         // canonical ObjID (for merged dirs, the winning ObjID)
	MergedObjIDs   []string       // for Option A merged dirs, all ObjIDs merged into this directory; for files, see mergeTwins
	Mode           uint32
	Size           int64
	MtimeNS        int64
	Target         string
	Extents        []ExtentRef
	ContentHash    string
	HeadOpID       OpID   // winning or conflict revision OpID
	IsConflictCopy bool   // true if projected conflict copy (MVR concurrent head or name collision)
	ConflictKind   string // "", "content", "name", "case"
	PrimaryPath    string // primary path this conflict relates to (if IsConflictCopy)
}

// Projection is the deterministic POSIX filesystem view computed from CRDTState.
type Projection struct {
	ByPath    map[string]*ProjectedEntry
	Children  map[string][]*ProjectedEntry // parentPath -> sorted children
	Conflicts []*ProjectedEntry
	LiveBlobs map[string]bool // all blob hashes referenced by any visible file or conflict copy
}

// effectiveNode is an object as a projection sees it.
type effectiveNode struct {
	objID          string
	kind           meta.InodeKind
	effectivePar   string
	effectiveName  string
	coveringDelVVs []VersionVector
	survivingHeads []FileRevision
	directAlive    bool
	alive          bool
}

// candidate is something that wants a name in a directory: files and symlinks, or a group of directories.
type candidate struct {
	isDirGroup bool
	dirs       []*effectiveNode // if isDirGroup
	leaf       *effectiveNode   // if !isDirGroup (file or symlink)
	merged     []string         // the objects of a file, that of leaf first, if there are several
	attrs      *effectiveNode   // the one of them whose permissions and time it has
	baseName   string
	prioHLC    HLC // the last one that was put there gets the name
	prioObjID  string
}

// mergeTwins makes one file of those with the same name and the same content. Machines often create the same
// file at the same time, such as when they fill a cache whose names are made from the content. Nobody would
// know what to do with a conflict between equal files.
//
// A file with several versions takes in those that have nothing else. Of files that have only some versions in
// common, the first one shows these. Permissions and times can differ, and
// everybody gets those of the object that was put there last: they do not change when somebody takes the
// other versions away. The objects stay what they are, so whoever changes or deletes the file has to do that
// to all of them, see Engine.replaceLocked.
func (s *CRDTState) mergeTwins(files []*candidate) []*candidate {
	byPrio := func(a, b *candidate) int {
		return cmp.Or(b.prioHLC.Compare(a.prioHLC), strings.Compare(a.prioObjID, b.prioObjID))
	}
	slices.SortFunc(files, byPrio)
	// What a file shows under its name comes first.
	contents := make(map[*candidate][]string, len(files))
	for _, f := range files {
		contents[f] = s.contentsOf(f.leaf.objID, f.leaf.survivingHeads)
	}
	within := func(a, b *candidate) bool {
		return !slices.ContainsFunc(contents[a], func(c string) bool { return !slices.Contains(contents[b], c) })
	}
	take := func(to, from *candidate) {
		for _, c := range []*candidate{to, from} {
			if c.merged == nil {
				c.merged = []string{c.leaf.objID}
			}
		}
		to.merged = append(to.merged, from.merged...)
	}
	var out []*candidate
	for _, f := range files {
		if i := slices.IndexFunc(out, func(o *candidate) bool { return within(f, o) }); i >= 0 {
			take(out[i], f)
			continue
		}
		var rest []*candidate
		for _, o := range out {
			if !within(o, f) {
				rest = append(rest, o)
				continue
			}
			if f.merged == nil { // the first one: the name keeps the content that it has
				f.prioHLC, f.prioObjID, f.attrs = o.prioHLC, o.prioObjID, o.attrs
				if i := slices.Index(contents[f], contents[o][0]); i > 0 {
					first := f.leaf.survivingHeads[i]
					f.leaf.survivingHeads = slices.Insert(slices.Delete(f.leaf.survivingHeads, i, i+1), 0, first)
					contents[f] = slices.Insert(slices.Delete(contents[f], i, i+1), 0, first.ContentHash)
				}
			}
			take(f, o)
		}
		out = append(rest, f)
	}
	slices.SortFunc(out, byPrio)
	shown := make(map[string]bool)
	for _, f := range out {
		if f.merged != nil {
			slices.Sort(f.merged[1:])
		}
		if len(out) > 1 {
			f.leaf.survivingHeads = slices.DeleteFunc(f.leaf.survivingHeads, func(h FileRevision) bool { return shown[h.ContentHash] })
			for _, h := range f.leaf.survivingHeads {
				shown[h.ContentHash] = true
			}
		}
	}
	return out
}

// emptyContent is the content of a file or symlink that nobody has written to.
func (n nodeTreeState) emptyContent() string {
	return ContentFingerprint(n.Kind, 0, n.Target, nil)
}

func (s *CRDTState) contentsOf(objID string, heads []FileRevision) []string {
	if len(heads) == 0 {
		return []string{s.Nodes[objID].emptyContent()}
	}
	out := make([]string, len(heads))
	for i, h := range heads {
		out[i] = h.ContentHash
	}
	return out
}

// contents returns the hash of every version of a file or symlink.
func (s *CRDTState) contents(objID string) []string { return s.contentsOf(objID, s.ActiveHeads(objID)) }

// samePlace reports whether two objects have the same path. Their directories can be different objects, too.
func (s *CRDTState) samePlace(a, b string) bool {
	for steps := 0; a != b && steps <= len(s.Nodes); steps++ {
		na, oka := s.Nodes[a]
		nb, okb := s.Nodes[b]
		if !oka || !okb {
			return false
		}
		nameA, nameB := na.Name, nb.Name
		if a, b = na.ParentObjID, nb.ParentObjID; a == TrashObjID {
			a, nameA = na.LastLiveParent, na.LastLiveName
		}
		if b == TrashObjID {
			b, nameB = nb.LastLiveParent, nb.LastLiveName
		}
		if nameA != nameB {
			return false
		}
	}
	return a == b
}

// Project computes a 100% deterministic, cycle-free, conflict-storm-free POSIX view of s.
// It never mutates s and produces identical results across all devices with the same CRDTState.
func (s *CRDTState) Project(opt ProjectionOptions) *Projection {
	proj := &Projection{
		ByPath:    make(map[string]*ProjectedEntry),
		Children:  make(map[string][]*ProjectedEntry),
		LiveBlobs: make(map[string]bool),
	}

	// --- Pass 1: Compute effective parent & covering DeleteVV horizon for every node ---
	eff := make(map[string]*effectiveNode, len(s.Nodes))
	for id, n := range s.Nodes {
		if id == RootObjID || id == TrashObjID {
			continue
		}
		en := &effectiveNode{
			objID: id,
			kind:  n.Kind,
		}
		if n.ParentObjID == TrashObjID {
			en.effectivePar = n.LastLiveParent
			en.effectiveName = n.LastLiveName
		} else {
			en.effectivePar = n.ParentObjID
			en.effectiveName = n.Name
		}
		if en.effectivePar == "" || en.effectivePar == TrashObjID {
			en.effectivePar = RootObjID
		}
		if en.effectiveName == "" {
			en.effectiveName = "recovered-" + shortObj(id)
		}
		eff[id] = en
	}

	// Break any theoretical cycle in LastLiveParent links deterministically (lowest CreateHLC/ObjID attaches to Root).
	breakEffectiveCycles := func() {
		visited := make(map[string]int, len(eff)) // 0=unvisited, 1=visiting, 2=done
		// Iterate in deterministic ObjID order.
		ids := make([]string, 0, len(eff))
		for id := range eff {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, start := range ids {
			if visited[start] != 0 {
				continue
			}
			var chain []string
			pos := make(map[string]int)
			cur := start
			for cur != "" && cur != RootObjID {
				if visited[cur] == 2 {
					break
				}
				if idx, inChain := pos[cur]; inChain {
					// Cycle found in chain[idx:]; deterministically attach the minimum node to RootObjID.
					minID := chain[idx]
					for _, cid := range chain[idx+1:] {
						nMin := s.Nodes[minID]
						nCur := s.Nodes[cid]
						if c := nCur.CreateHLC.Compare(nMin.CreateHLC); c < 0 || (c == 0 && cid < minID) {
							minID = cid
						}
					}
					eff[minID].effectivePar = RootObjID
					break
				}
				en, ok := eff[cur]
				if !ok {
					break
				}
				pos[cur] = len(chain)
				chain = append(chain, cur)
				visited[cur] = 1
				cur = en.effectivePar
			}
			for _, cid := range chain {
				visited[cid] = 2
			}
		}
	}
	breakEffectiveCycles()

	// Collect all covering DeleteVVs along each node's effective ancestor chain up to RootObjID. The deletion
	// of a directory covers what was in it: not what somebody has moved there at the same time, alone or
	// with a directory around it.
	var moves []OpID
	for id, en := range eff {
		cur := id
		moves = moves[:0]
		for steps := 0; cur != "" && cur != RootObjID && steps <= len(eff)+2; steps++ {
			n, ok := s.Nodes[cur]
			if !ok {
				break
			}
			if n.ParentObjID == TrashObjID && n.DeleteVV != nil && !slices.ContainsFunc(moves, func(m OpID) bool { return !n.DeleteVV.Observed(m) }) {
				en.coveringDelVVs = append(en.coveringDelVVs, n.DeleteVV)
			}
			if !n.LastLiveMoveID.IsZero() {
				moves = append(moves, n.LastLiveMoveID)
			}
			curEn, ok := eff[cur]
			if !ok {
				break
			}
			cur = curEn.effectivePar
		}
		// If effectivePar doesn't exist (e.g. parent op hasn't arrived yet out-of-order), attach to RootObjID
		// so the node is never silently dropped while waiting for out-of-order parent creation.
		if en.effectivePar != RootObjID {
			if _, ok := eff[en.effectivePar]; !ok {
				en.effectivePar = RootObjID
			}
		}
	}

	observedByAny := func(dvs []VersionVector, opID OpID) bool {
		for _, dv := range dvs {
			if dv.Observed(opID) {
				return true
			}
		}
		return false
	}

	// Created, moved, or taken out of the trash by somebody who did not know that it was deleted.
	handledSince := func(en *effectiveNode, n nodeTreeState) bool {
		for _, op := range []OpID{n.CreateOpID, n.LastLiveMoveID, n.UndeleteID} {
			if !op.IsZero() && !observedByAny(en.coveringDelVVs, op) {
				return true
			}
		}
		return false
	}

	// Determine direct liveness & surviving heads for each node.
	for id, en := range eff {
		n := s.Nodes[id]
		if len(en.coveringDelVVs) == 0 {
			// Not under any trash node -> live!
			en.directAlive = true
			en.alive = true
			if n.Kind != meta.KindDir {
				en.survivingHeads = s.ActiveHeads(id)
			}
			continue
		}

		// Under at least one trash node (direct or ancestor rm -rf): apply Causal Edit-Wins!
		if n.Kind == meta.KindDir {
			if handledSince(en, n) {
				en.directAlive = true
				en.alive = true
			}
			continue
		}

		// File or Symlink: check surviving content heads first.
		allHeads := s.ActiveHeads(id)
		var surviving []FileRevision
		for _, h := range allHeads {
			if !observedByAny(en.coveringDelVVs, h.OpID) {
				surviving = append(surviving, h)
			}
		}
		if len(surviving) > 0 {
			en.survivingHeads = surviving
			en.directAlive = true
			en.alive = true
			continue
		}
		// Newly created empty file or concurrently moved file not observed by delete!
		if handledSince(en, n) {
			en.survivingHeads = allHeads
			en.directAlive = true
			en.alive = true
		}
	}

	// Propagate minimal ancestor skeleton resurrection upward from every alive node!
	for _, en := range eff {
		if !en.directAlive {
			continue
		}
		cur := en.effectivePar
		for steps := 0; cur != "" && cur != RootObjID && steps <= len(eff)+2; steps++ {
			parEn, ok := eff[cur]
			if !ok {
				break
			}
			parEn.alive = true
			cur = parEn.effectivePar
		}
	}

	// Build adjacency map for alive nodes only: effectiveParent -> []*effectiveNode
	aliveChildren := make(map[string][]*effectiveNode)
	for _, en := range eff {
		if !en.alive {
			continue
		}
		aliveChildren[en.effectivePar] = append(aliveChildren[en.effectivePar], en)
	}

	// Root entry
	rootEntry := &ProjectedEntry{
		Path:         "/",
		Name:         "",
		Kind:         meta.KindDir,
		ObjID:        RootObjID,
		MergedObjIDs: []string{RootObjID},
		Mode:         0o755,
	}
	proj.ByPath["/"] = rootEntry

	// --- Pass 2: Recursive deterministic POSIX projection with Option A Dir Auto-Merge ---
	var projectDir func(parentPath string, parentObjIDs []string)
	projectDir = func(parentPath string, parentObjIDs []string) {
		// Gather all alive children across ALL merged ObjIDs of this directory.
		var rawKids []*effectiveNode
		for _, pid := range parentObjIDs {
			rawKids = append(rawKids, aliveChildren[pid]...)
		}
		if len(rawKids) == 0 {
			return
		}

		// Group children by name. What is shown for it can differ, see display.
		byName := make(map[string][]*effectiveNode)
		var shown []string
		for _, k := range rawKids {
			if _, ok := byName[k.effectiveName]; !ok {
				shown = append(shown, k.effectiveName)
			}
			byName[k.effectiveName] = append(byName[k.effectiveName], k)
		}
		sort.Strings(shown)
		// The ID is in a name that Windows does not allow, so what is merged gets one name.
		display := func(name, objID string) string {
			if opt.WindowsNames {
				return sanitizeWindowsName(name, objID)
			}
			return name
		}

		// Used names in this directory (for exact and optional case-insensitive uniqueness).
		usedExact := make(map[string]bool)
		usedFold := make(map[string]bool)

		// Something in this directory can really have a name that would be made up for a copy, such as after
		// a machine has left the directory out for a while. It keeps the name.
		var cands []*candidate
		var real map[string]bool // baseName of cands
		key := func(name string) string {
			if opt.CaseInsensitive {
				return names.Fold(name)
			}
			return name
		}
		isReal := func(name string) bool {
			if real == nil {
				real = make(map[string]bool, len(cands))
				for _, c := range cands {
					real[key(c.baseName)] = true
				}
			}
			return real[key(name)]
		}

		claimName := func(desired string, madeUp bool, conflictSuffix string) (finalName string, wasDisambiguated bool) {
			tryFree := func(cand string) bool {
				if usedExact[cand] {
					return false
				}
				if opt.CaseInsensitive && usedFold[names.Fold(cand)] {
					return false
				}
				return !madeUp || !isReal(cand)
			}
			if tryFree(desired) {
				usedExact[desired] = true
				if opt.CaseInsensitive {
					usedFold[names.Fold(desired)] = true
				}
				return desired, false
			}
			madeUp = true
			cand := insertSuffixBeforeExt(desired, conflictSuffix)
			for n := 2; !tryFree(cand); n++ {
				cand = insertSuffixBeforeExt(desired, fmt.Sprintf("%s-%d", conflictSuffix, n))
			}
			usedExact[cand] = true
			if opt.CaseInsensitive {
				usedFold[names.Fold(cand)] = true
			}
			return cand, true
		}

		// Build candidates across all names (deterministic ordering across names, including case-fold groups).
		for _, name := range shown {
			kids := byName[name]
			var dirs []*effectiveNode
			var leaves []*candidate
			for _, k := range kids {
				if k.kind == meta.KindDir {
					dirs = append(dirs, k)
					continue
				}
				leaves = append(leaves, &candidate{
					leaf: k, attrs: k,
					// Not the last edit: files must not trade names while a program saves to one of them.
					prioHLC:   s.Nodes[k.objID].PlacedHLC,
					prioObjID: k.objID,
				})
			}
			if len(leaves) > 1 {
				leaves = s.mergeTwins(leaves)
			}
			// Option A: all concurrent KindDir nodes with the exact same name merge into ONE dir candidate!
			if len(dirs) > 0 {
				sort.Slice(dirs, func(i, j int) bool {
					ni, nj := s.Nodes[dirs[i].objID], s.Nodes[dirs[j].objID]
					if c := ni.CreateHLC.Compare(nj.CreateHLC); c != 0 {
						return c < 0 // earliest created dir is canonical representative
					}
					return dirs[i].objID < dirs[j].objID
				})
				// Group priority for file-vs-dir tie-break uses the highest PlacedHLC among merged dirs.
				bestHLC := s.Nodes[dirs[0].objID].PlacedHLC
				for _, d := range dirs[1:] {
					if h := s.Nodes[d.objID].PlacedHLC; h.Compare(bestHLC) > 0 {
						bestHLC = h
					}
				}
				cands = append(cands, &candidate{
					isDirGroup: true,
					dirs:       dirs,
					baseName:   display(name, dirs[0].objID),
					prioHLC:    bestHLC,
					prioObjID:  dirs[0].objID,
				})
			}
			for _, c := range leaves {
				c.baseName = display(name, c.leaf.objID)
				cands = append(cands, c)
			}
		}

		// Sort candidates so within any exact-name OR case-fold collision group,
		// the deterministic winner claims the primary name FIRST (highest prioHLC, tie-break ObjID)!
		sort.Slice(cands, func(i, j int) bool {
			li, lj := names.Fold(cands[i].baseName), names.Fold(cands[j].baseName)
			if li != lj {
				return li < lj
			}
			if c := cands[i].prioHLC.Compare(cands[j].prioHLC); c != 0 {
				return c > 0
			}
			return cands[i].prioObjID < cands[j].prioObjID
		})

		type deferredDir struct {
			dirPath string
			objIDs  []string
		}
		var subdirs []deferredDir
		var outKids []*ProjectedEntry

		joinChild := func(name string) string {
			if parentPath == "/" {
				return "/" + name
			}
			return parentPath + "/" + name
		}

		for _, c := range cands {
			if c.isDirGroup {
				winNode := s.Nodes[c.dirs[0].objID]
				tag := fmt.Sprintf(" (conflict-%s-%s)", ShortDeviceTag(winNode.CreateOpID.Device), shortObj(winNode.ObjID))
				if opt.CaseInsensitive && usedFold[names.Fold(c.baseName)] && !usedExact[c.baseName] {
					tag = fmt.Sprintf(" (case-conflict-%s)", shortObj(winNode.ObjID))
				}
				finalName, disamb := claimName(c.baseName, false, tag)
				fullPath := joinChild(finalName)

				mergedIDs := make([]string, len(c.dirs))
				for i, d := range c.dirs {
					mergedIDs[i] = d.objID
				}
				mode := winNode.Mode
				if mode == 0 {
					mode = 0o755
				}
				var mtime int64
				if a, ok := s.Attrs[winNode.ObjID]; ok {
					if a.Mode != 0 {
						mode = a.Mode
					}
					mtime = a.MtimeNS
				}
				pe := &ProjectedEntry{
					Path:           fullPath,
					Name:           finalName,
					Kind:           meta.KindDir,
					ObjID:          winNode.ObjID,
					MergedObjIDs:   mergedIDs,
					Mode:           mode,
					MtimeNS:        mtime,
					IsConflictCopy: disamb,
				}
				if disamb {
					if strings.Contains(tag, "case-conflict") {
						pe.ConflictKind = "case"
					} else {
						pe.ConflictKind = "name"
					}
					pe.PrimaryPath = joinChild(c.baseName)
					proj.Conflicts = append(proj.Conflicts, pe)
				}
				proj.ByPath[fullPath] = pe
				outKids = append(outKids, pe)
				subdirs = append(subdirs, deferredDir{dirPath: fullPath, objIDs: mergedIDs})
				continue
			}

			// File or Symlink
			lf := c.leaf
			node := s.Nodes[lf.objID]
			tag := fmt.Sprintf(" (conflict-%s-%s)", ShortDeviceTag(node.CreateOpID.Device), shortObj(node.ObjID))
			if opt.CaseInsensitive && usedFold[names.Fold(c.baseName)] && !usedExact[c.baseName] {
				tag = fmt.Sprintf(" (case-conflict-%s)", shortObj(node.ObjID))
			}
			finalName, disamb := claimName(c.baseName, false, tag)
			fullPath := joinChild(finalName)

			var primary *ProjectedEntry
			if len(lf.survivingHeads) == 0 {
				mode := node.Mode
				if mode == 0 {
					mode = 0o644
				}
				var mtime int64
				if a, ok := s.Attrs[node.ObjID]; ok {
					if a.Mode != 0 {
						mode = a.Mode
					}
					mtime = a.MtimeNS
				}
				primary = &ProjectedEntry{
					Path:           fullPath,
					Name:           finalName,
					Kind:           node.Kind,
					ObjID:          node.ObjID,
					MergedObjIDs:   c.merged,
					Mode:           mode,
					Target:         node.Target,
					MtimeNS:        mtime,
					ContentHash:    node.emptyContent(),
					IsConflictCopy: disamb,
				}
			} else {
				h0, from := lf.survivingHeads[0], c.attrs
				look := h0
				if from != lf && len(from.survivingHeads) > 0 {
					look = from.survivingHeads[0]
				}
				mode := look.Mode
				if mode == 0 {
					mode = s.Nodes[from.objID].Mode
				}
				if mode == 0 {
					mode = 0o644
				}
				mtime := look.MtimeNS
				if a, ok := s.Attrs[from.objID]; ok && a.HLC.Compare(look.HLC) > 0 {
					if a.Mode != 0 {
						mode = a.Mode
					}
					if a.MtimeNS != 0 {
						mtime = a.MtimeNS
					}
				}
				primary = &ProjectedEntry{
					Path:           fullPath,
					Name:           finalName,
					Kind:           node.Kind,
					ObjID:          node.ObjID,
					MergedObjIDs:   c.merged,
					Mode:           mode,
					Size:           h0.Size,
					MtimeNS:        mtime,
					Target:         h0.Target,
					Extents:        h0.Extents,
					ContentHash:    h0.ContentHash,
					HeadOpID:       h0.OpID,
					IsConflictCopy: disamb,
				}
				for _, e := range h0.Extents {
					proj.LiveBlobs[e.BlobHash] = true
				}
			}
			if disamb {
				if strings.Contains(tag, "case-conflict") {
					primary.ConflictKind = "case"
				} else {
					primary.ConflictKind = "name"
				}
				primary.PrimaryPath = joinChild(c.baseName)
				proj.Conflicts = append(proj.Conflicts, primary)
			}
			proj.ByPath[fullPath] = primary
			outKids = append(outKids, primary)

			// Emit deterministic virtual conflict copies for any remaining concurrent MVR heads!
			if len(lf.survivingHeads) > 1 {
				for _, loseHead := range lf.survivingHeads[1:] {
					revTag := fmt.Sprintf(" (conflict-%s-%d)", ShortDeviceTag(loseHead.OpID.Device), loseHead.OpID.Seq)
					cName, _ := claimName(insertSuffixBeforeExt(finalName, revTag), true, fmt.Sprintf("-%s", shortHex(loseHead.ContentHash)))
					cPath := joinChild(cName)
					mode := loseHead.Mode
					if mode == 0 {
						mode = primary.Mode
					}
					ce := &ProjectedEntry{
						Path:           cPath,
						Name:           cName,
						Kind:           node.Kind,
						ObjID:          node.ObjID,
						MergedObjIDs:   c.merged,
						Mode:           mode,
						Size:           loseHead.Size,
						MtimeNS:        loseHead.MtimeNS,
						Target:         loseHead.Target,
						Extents:        loseHead.Extents,
						ContentHash:    loseHead.ContentHash,
						HeadOpID:       loseHead.OpID,
						IsConflictCopy: true,
						ConflictKind:   "content",
						PrimaryPath:    fullPath,
					}
					for _, e := range loseHead.Extents {
						proj.LiveBlobs[e.BlobHash] = true
					}
					proj.ByPath[cPath] = ce
					proj.Conflicts = append(proj.Conflicts, ce)
					outKids = append(outKids, ce)
				}
			}
		}

		sort.Slice(outKids, func(i, j int) bool { return outKids[i].Name < outKids[j].Name })
		proj.Children[parentPath] = outKids

		for _, sd := range subdirs {
			projectDir(sd.dirPath, sd.objIDs)
		}
	}

	projectDir("/", []string{RootObjID})
	sort.Slice(proj.Conflicts, func(i, j int) bool { return proj.Conflicts[i].Path < proj.Conflicts[j].Path })
	return proj
}

// shortObj tells files with the same name apart. The IDs of a mount begin with the time, so files that are
// about as old have only the end for themselves.
func shortObj(id string) string { return id[max(0, len(id)-6):] }

func shortHex(s string) string {
	if len(s) >= 6 {
		return s[:6]
	}
	return s
}

// CopiesPrefix is what the names of all conflict copies of a file begin with.
func CopiesPrefix(name string) string {
	const tag = " (conflict-"
	before, _, _ := strings.Cut(insertSuffixBeforeExt(name, tag+"\x00"), "\x00")
	return before
}

var numberedCopy = regexp.MustCompile(`^(.* \((?:case-)?conflict-[^()]+\))((?:-[0-9a-f]+)*)(\.[^.]*)?$`)

// CopyKey is the same for the names of all conflict copies that differ only in what comes after the tag:
// the second one has a number there, because the name was taken. key is empty for other names.
func CopyKey(name string) (key string, numbered bool) {
	m := numberedCopy.FindStringSubmatch(name)
	if m == nil {
		return "", false
	}
	return m[1] + m[3], m[2] != ""
}

func insertSuffixBeforeExt(name, suffix string) string {
	ext := path.Ext(name)
	if ext != "" && ext != name && len(ext) <= 12 {
		base := strings.TrimSuffix(name, ext)
		return base + suffix + ext
	}
	return name + suffix
}

var windowsReservedNames = map[string]bool{
	"CON": true, "PRN": true, "AUX": true, "NUL": true,
	"COM1": true, "COM2": true, "COM3": true, "COM4": true, "COM5": true,
	"COM6": true, "COM7": true, "COM8": true, "COM9": true,
	"LPT1": true, "LPT2": true, "LPT3": true, "LPT4": true, "LPT5": true,
	"LPT6": true, "LPT7": true, "LPT8": true, "LPT9": true,
}

// LocalName returns the name under which something from the vault can exist here: with windows, one
// without the characters that Windows does not allow. Two different names never become the same.
func LocalName(name, id string, windows bool) string {
	if windows {
		return sanitizeWindowsName(name, id)
	}
	return name
}

// CaseConflictName is the name of the second of two files whose names only differ in case, where that
// is not enough.
func CaseConflictName(name, id string) string {
	return insertSuffixBeforeExt(name, fmt.Sprintf(" (case-conflict-%s)", shortObj(id)))
}

func sanitizeWindowsName(name, objID string) string {
	var b strings.Builder
	changed := false
	for _, r := range name {
		switch {
		case r < 0x20 || strings.ContainsRune(`<>:"/\|?*`, r):
			b.WriteByte('_')
			changed = true
		default:
			b.WriteRune(r)
		}
	}
	out := b.String()
	trimmed := strings.TrimRight(out, " .")
	if trimmed != out {
		out = trimmed
		changed = true
	}
	if out == "" {
		out = "_"
		changed = true
	}
	stem := out
	if dot := strings.IndexByte(stem, '.'); dot >= 0 {
		stem = stem[:dot]
	}
	if windowsReservedNames[strings.ToUpper(stem)] {
		changed = true
	}
	if changed {
		return insertSuffixBeforeExt(out, " (win-"+shortObj(objID)+")")
	}
	return out
}
