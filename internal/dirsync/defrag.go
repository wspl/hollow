package dirsync

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// The second gear of gc takes the blobs that are still used out of sparse and tiny packs and puts them
// into new ones, without decrypting them. A vault may have many snapshots of databases with hundreds of
// thousands of blobs each, so their lists are never in memory together: they are read once to choose the
// packs, once more to learn where the blobs of these packs belong, and a last time to change them.

const (
	// One round of a repack moves at most so many blobs (about 100 bytes of memory each, plus the names
	// of their files) and bytes. Each round is complete, so not more is lost if the next one fails. More
	// rounds would write the lists of the snapshots more often.
	repackRoundBlobs = 1 << 20
	repackRoundBytes = 16 << 30

	// A gap in what is needed of a pack up to repackMaxGap is cheaper to download than another request.
	repackMaxGap    = 1 << 20
	repackDownloads = 16
	repackUploads   = 3
	// So many blobs are in a pack at most, however small they are.
	repackPackBlobs = 16384
)

type repackPack struct {
	hsync.PackRef
	createdNS int64
	synced    bool // the sync engine knows it
	blobs     int  // that are used
	used      int64
	download  int64 // what has to be downloaded for them
}

func (p *repackPack) ratio() float64 { return min(1, float64(p.used)/float64(p.Size)) }

// runGear2DefragLocked repacks what is worth it. vault.Spans has what backups use.
func (m *Manager) runGear2DefragLocked(
	ctx context.Context,
	opt GCOptions,
	grace time.Duration,
	rep *GCReport,
	vault *hsync.VaultReader,
	listed []store.SnapshotInfo,
	fixed map[string]bool, // packs that must stay as they are
) (syncChanged bool, err error) {
	if opt.MinLiveRatio <= 0 || opt.MinLiveRatio > 1 {
		opt.MinLiveRatio = 0.60
	}
	if opt.TargetPackSize <= 0 {
		opt.TargetPackSize = m.cfg.TargetPackSize
	}
	if opt.TargetPackSize <= 0 {
		opt.TargetPackSize = 16 << 20
	}
	spans := vault.Spans
	vault.Spans = nil
	todo, err := m.chooseRepack(opt, grace, rep, spans, listed, fixed)
	if err != nil {
		return false, err
	}
	rep.RepackedPacks = len(todo)
	if opt.DryRun {
		var size int64
		for _, p := range todo {
			size += p.Size
			rep.MovedBlobs += p.blobs
			rep.DownloadBytes += p.download
			rep.UploadBytes += p.used
		}
		rep.ReclaimedBytes += max(0, size-rep.UploadBytes)
		return false, nil
	}
	for len(todo) > 0 {
		n, blobs, used := 0, 0, int64(0)
		for n < len(todo) && (n == 0 || blobs+todo[n].blobs <= repackRoundBlobs && used+todo[n].used <= repackRoundBytes) {
			blobs += todo[n].blobs
			used += todo[n].used
			n++
		}
		changed, err := m.repackRound(ctx, opt, rep, vault, todo[:n], blobs)
		syncChanged = syncChanged || changed
		if err != nil {
			return syncChanged, fmt.Errorf("repack: %w", err)
		}
		todo = todo[n:]
	}
	return syncChanged, nil
}

// chooseRepack returns the packs that are worth a repack, those with the least use first.
func (m *Manager) chooseRepack(opt GCOptions, grace time.Duration, rep *GCReport, spans *hsync.PackSpans, listed []store.SnapshotInfo, fixed map[string]bool) ([]*repackPack, error) {
	m.eachSyncedBlob(func(_ string, _ int64, br hsync.BlobRecord) error {
		spans.Add(br)
		return nil
	})

	packs := make(map[string]*repackPack)
	own, err := m.state.ListSnapshotPacks()
	if err != nil {
		return nil, fmt.Errorf("gc: %w", err)
	}
	for _, p := range own {
		packs[p.PackID] = &repackPack{PackRef: hsync.PackRef{PackID: p.PackID, RemoteID: p.RemoteID, Size: p.Size}, createdNS: p.CreatedNS}
	}
	for _, pk := range m.eng.KnownPacks() {
		p := packs[pk.PackID]
		if p == nil {
			p = &repackPack{PackRef: hsync.PackRef{PackID: pk.PackID}, createdNS: pk.CreatedNS}
			packs[pk.PackID] = p
		}
		p.synced = true
		p.RemoteID = cmp.Or(p.RemoteID, pk.RemoteID)
		p.Size = cmp.Or(p.Size, pk.Size)
	}
	// Backups of other machines use packs that are not in the books of this one.
	nowNS := m.cfg.NowFn().UnixNano()
	present := make(map[string]bool, len(listed))
	for _, l := range listed {
		id := strings.TrimSuffix(l.Name, ".hpk")
		present[id] = true
		if packs[id] == nil && (opt.GracePeriod != nil || nowNS-l.ModTime.UnixNano() >= foreignGrace.Nanoseconds()) {
			packs[id] = &repackPack{PackRef: hsync.PackRef{PackID: id, RemoteID: l.RemoteID, Size: l.Size}, createdNS: l.ModTime.UnixNano()}
		}
	}

	var sparse, tiny []*repackPack
	for _, id := range spans.Packs() {
		p := packs[id]
		if p == nil || p.Size <= 0 || fixed[id] {
			continue
		}
		if !present[id] {
			continue // a snapshot lacks it, which its machine will notice
		}
		if grace > 0 && p.createdNS > 0 && nowNS-p.createdNS < grace.Nanoseconds() {
			continue
		}
		used, ok := spans.Of(id)
		if !ok || len(used) == 0 {
			continue
		}
		p.blobs = len(used)
		end := int64(0)
		for i, s := range used {
			p.used += s.Length
			if i > 0 && s.Offset-end <= repackMaxGap {
				p.download += max(0, s.Offset+s.Length-end)
			} else {
				p.download += s.Length
			}
			end = max(end, s.Offset+s.Length)
		}
		switch {
		case p.ratio() < opt.MinLiveRatio:
			sparse = append(sparse, p)
		case p.Size < opt.MinPackSize:
			tiny = append(tiny, p)
		}
	}
	slices.SortStableFunc(sparse, func(a, b *repackPack) int { return cmp.Compare(a.ratio(), b.ratio()) })
	slices.SortStableFunc(tiny, func(a, b *repackPack) int { return cmp.Compare(a.Size, b.Size) })
	rep.SparsePacks = len(sparse)

	// Tiny packs only move if there are fewer packs afterwards.
	worthIt := func(tiny, sparse []*repackPack) bool {
		var used int64
		for _, p := range tiny {
			used += p.used
		}
		return len(tiny) >= 2 && (used+opt.TargetPackSize-1)/opt.TargetPackSize < int64(len(tiny)) || len(tiny) >= 1 && len(sparse) >= 1
	}
	if !worthIt(tiny, sparse) {
		tiny = nil
	}
	rep.TinyPacks = len(tiny)
	if opt.MaxMoveBytes <= 0 {
		return append(sparse, tiny...), nil
	}
	room := opt.MaxMoveBytes
	split := func(packs []*repackPack, atLeast int) (now, later []*repackPack) {
		n := 0
		for n < len(packs) && (n < atLeast || packs[n].used <= room) {
			room -= packs[n].used
			n++
		}
		return packs[:n:n], packs[n:]
	}
	sparse, later := split(sparse, 1) // one, or a small limit would never get anywhere
	tiny, tinyLater := split(tiny, 0)
	if !worthIt(tiny, sparse) {
		tiny, tinyLater = nil, append(tiny, tinyLater...)
	}
	if worthIt(tinyLater, later) {
		later = append(later, tinyLater...)
	}
	rep.LeftPacks = len(later)
	return append(sparse, tiny...), nil
}

// eachSyncedBlob calls fn with all blobs that synced files use, and where in the files they are if that is
// known.
func (m *Manager) eachSyncedBlob(fn func(path string, offset int64, br hsync.BlobRecord) error) error {
	proj := m.eng.Project()
	for path, pe := range proj.ByPath {
		for _, ex := range pe.Extents {
			if ex.BlobHash == "" {
				continue
			}
			if br, ok := m.eng.LookupLiveBlob(ex.BlobHash); ok {
				if err := fn(path, ex.FileOffset, br); err != nil {
					return err
				}
			}
		}
	}
	// The paths may lack some. One that is read from another pack is not in use here: after a repack,
	// the old packs stay until all devices know the new ones.
	for _, pk := range m.eng.KnownPacks() {
		for _, br := range pk.Blobs {
			if !proj.LiveBlobs[br.Hash] {
				continue
			}
			if at, ok := m.eng.LookupLiveBlob(br.Hash); ok && at.PackID == pk.PackID {
				if err := fn("", 0, at); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// movingBlobs are the blobs that a round of a repack moves.
type movingBlobs struct {
	packs map[string]int32 // that they are in, by ID
	index map[[32]byte]int32
	list  []movingBlob
	files []repackFile
	fileN map[repackFile]int32
}

type movingBlob struct {
	hash       [32]byte
	fileOffset int64
	rawLen     int64
	offset     uint32 // in the pack
	encLen     uint32
	pack       int32 // where it is, and later the number of the new pack
	file       int32 // -1 if not known
	age        int32 // of the newest snapshot that uses it
	flags      uint8
}

type repackFile struct{ folder, path string }

const syncedAge = math.MaxInt32 // of blobs that no backup uses

func newMovingBlobs(packs []*repackPack, blobs int) *movingBlobs {
	b := &movingBlobs{
		packs: make(map[string]int32, len(packs)),
		index: make(map[[32]byte]int32, blobs),
		list:  make([]movingBlob, 0, blobs),
		fileN: make(map[repackFile]int32),
	}
	for i, p := range packs {
		b.packs[p.PackID] = int32(i)
	}
	return b
}

// add notes a blob if it is in one of the packs.
func (b *movingBlobs) add(br hsync.BlobRecord) (n int32, ok bool, err error) {
	pack, ok := b.packs[br.PackID]
	if !ok {
		return 0, false, nil
	}
	hash, err := crypto.ParseHashHex(br.Hash)
	if err != nil {
		return 0, false, err
	}
	n, ok = b.index[hash]
	if ok && b.list[n].pack <= pack {
		return n, true, nil
	}
	if br.PackOffset < 0 || br.EncLen < 0 || br.PackOffset+br.EncLen > math.MaxUint32 {
		return 0, false, fmt.Errorf("blob %s cannot be at %d+%d in pack %s", br.Hash, br.PackOffset, br.EncLen, br.PackID)
	}
	if !ok {
		n = int32(len(b.list))
		b.index[hash] = n
		b.list = append(b.list, movingBlob{hash: hash, file: -1, age: syncedAge})
	}
	at := &b.list[n] // of several copies, the one in the first pack moves
	at.pack, at.offset, at.encLen, at.rawLen, at.flags = pack, uint32(br.PackOffset), uint32(br.EncLen), br.RawLen, br.Flags
	return n, true, nil
}

// place notes where in a file a blob is. What the newest snapshot says counts.
func (b *movingBlobs) place(n int32, f repackFile, offset int64, age int32) {
	at := &b.list[n]
	if at.file >= 0 && age > at.age {
		return
	}
	file, ok := b.fileN[f]
	if !ok {
		file = int32(len(b.files))
		b.fileN[f] = file
		b.files = append(b.files, f)
	}
	if at.file < 0 || age < at.age || cmp.Or(compareFiles(f, b.files[at.file]), cmp.Compare(offset, at.fileOffset)) < 0 {
		at.file, at.fileOffset, at.age = file, offset, age
	}
}

func compareFiles(a, b repackFile) int {
	return cmp.Or(strings.Compare(a.folder, b.folder), strings.Compare(a.path, b.path))
}

// sortFiles replaces the numbers of the files by their rank, and forgets the names.
func (b *movingBlobs) sortFiles() {
	order := make([]int32, len(b.files))
	for i := range order {
		order[i] = int32(i)
	}
	slices.SortFunc(order, func(x, y int32) int { return compareFiles(b.files[x], b.files[y]) })
	rank := make([]int32, len(order))
	for i, n := range order {
		rank[n] = int32(i)
	}
	for i := range b.list {
		if at := &b.list[i]; at.file >= 0 {
			at.file = rank[at.file]
		} else {
			at.file = math.MaxInt32
		}
	}
	b.files, b.fileN = nil, nil
}

// compare says which of two blobs comes first in the new packs. What the newest snapshot has of a file is
// together, in the order of the file. What only older snapshots have comes after it, by the last snapshot
// that has it: this goes away together too.
func (b *movingBlobs) compare(x, y int32) int {
	p, q := &b.list[x], &b.list[y]
	return cmp.Or(
		cmp.Compare(p.age, q.age),
		cmp.Compare(p.file, q.file),
		cmp.Compare(p.fileOffset, q.fileOffset),
		cmp.Compare(p.pack, q.pack),
		cmp.Compare(p.offset, q.offset),
		bytes.Compare(p.hash[:], q.hash[:]),
	)
}

// fetchedBlob is a blob whose bytes are in memory.
type fetchedBlob struct {
	n    int32
	data []byte
}

type repackRange struct {
	pack       int32
	start, end int64
	blobs      []int32
}

func (m *Manager) repackRound(ctx context.Context, opt GCOptions, rep *GCReport, vault *hsync.VaultReader, packs []*repackPack, blobs int) (syncChanged bool, err error) {
	old := make(map[string]bool, len(packs))
	for _, p := range packs {
		old[p.PackID] = true
	}

	// Find out which blobs move, and where in which files they are.
	b := newMovingBlobs(packs, blobs)
	if err := vault.EachUser(ctx, old, func(age int, snap *hsync.BackupSnapshot, sh *hsync.BackupTreeShard) error {
		for _, br := range sh.Blobs {
			if _, _, err := b.add(br); err != nil {
				return err
			}
		}
		for i := range sh.Entries {
			f := repackFile{"b" + snap.FolderID, sh.Entries[i].RelPath}
			for _, ex := range sh.Entries[i].Extents {
				n, ok, err := b.add(sh.Blobs[ex.BlobHash])
				if err != nil {
					return err
				}
				if ok {
					b.place(n, f, ex.FileOffset, int32(age))
				}
			}
		}
		return nil
	}); err != nil {
		return false, fmt.Errorf("read the backup snapshots: %w", err)
	}
	if err := m.eachSyncedBlob(func(path string, offset int64, br hsync.BlobRecord) error {
		n, ok, err := b.add(br)
		if ok && path != "" {
			b.place(n, repackFile{"c", path}, offset, syncedAge)
		}
		return err
	}); err != nil {
		return false, err
	}
	b.sortFiles()

	// Move them.
	target, down, up, err := m.moveBlobs(ctx, opt, packs, b)
	rep.NewPacks += len(target)
	rep.MovedBlobs += len(b.list)
	rep.DownloadBytes += down
	rep.UploadBytes += up
	if err != nil {
		return false, err
	}

	// Before any old pack goes away, the vault has to know where its blobs are now.
	record := func(n int32) hsync.BlobRecord {
		at := &b.list[n]
		to := &target[at.pack]
		return hsync.BlobRecord{
			Hash: crypto.HashHex(at.hash), PackID: to.PackID, RemoteID: to.RemoteID, PackOffset: int64(at.offset),
			EncLen: int64(at.encLen), RawLen: at.rawLen, Flags: at.flags,
		}
	}
	if m.registerMoved(packs, target, b, record) {
		syncChanged = true
		if err := m.publishGC(ctx); err != nil {
			return true, err
		}
	}
	// If this does not get to its end, the next gc completes the books of this machine.
	if err := m.state.SaveKV(kvRepacking, []byte("1")); err != nil {
		return syncChanged, err
	}
	changed, err := vault.MoveBlobs(ctx, old, func(br hsync.BlobRecord) (hsync.BlobRecord, bool) {
		hash, err := crypto.ParseHashHex(br.Hash)
		if err != nil {
			return br, false
		}
		n, ok := b.index[hash]
		if !ok {
			return br, false // of a snapshot that is new; the old pack stays
		}
		return record(n), true
	})
	rep.RewrittenSnapshots += changed.Snapshots
	// Some may have been deleted since they were read, and are back now.
	if ferr := hsync.FinishSnapshotDeletions(ctx, m.syncStore); ferr != nil {
		err = errors.Join(err, ferr)
	}
	if err != nil {
		return syncChanged, err
	}
	// The books come after the snapshots: the next gc removes packs that did not get into use, and the
	// books would lose the blobs in them.
	byHash := make([]int32, len(b.list))
	for i := range byHash {
		byHash[i] = int32(i)
	}
	slices.SortFunc(byHash, func(x, y int32) int { return bytes.Compare(b.list[x].hash[:], b.list[y].hash[:]) })
	if err := m.state.moveBlobs(len(byHash), func(i int) hsync.BlobRecord { return record(byHash[i]) }); err != nil {
		return syncChanged, fmt.Errorf("note the new packs: %w", err)
	}
	for id := range changed.Folders {
		// The next backup finds the lists it has made under their new names. Otherwise it would make
		// all of them again.
		if err := m.state.UpdateSnapshotShardsAfterDefrag(id, changed.Shards); err != nil {
			return syncChanged, err
		}
		if err := m.refreshSnapshotOnlyTreeHashLocked(id); err != nil {
			return syncChanged, err
		}
	}
	if err := m.state.SaveKV(kvRepacking, []byte("0")); err != nil {
		return syncChanged, err
	}
	return syncChanged, m.removeRepacked(ctx, opt, rep, vault, packs, up)
}

// moveBlobs copies the blobs into new packs, which b.list has then instead of the old ones.
func (m *Manager) moveBlobs(ctx context.Context, opt GCOptions, packs []*repackPack, b *movingBlobs) (target []hsync.PackRef, down, up int64, err error) {
	// Blobs by their place in the old packs, and packs by their first blob: packs with parts of the same
	// file are in memory at the same time then.
	order := make([]int32, len(b.list))
	for i := range order {
		order[i] = int32(i)
	}
	slices.SortFunc(order, func(x, y int32) int {
		p, q := &b.list[x], &b.list[y]
		return cmp.Or(cmp.Compare(p.pack, q.pack), cmp.Compare(p.offset, q.offset))
	})
	type source struct {
		blobs []int32
		first int32
	}
	var sources []source
	for len(order) > 0 {
		pack := b.list[order[0]].pack
		n := 1
		for n < len(order) && b.list[order[n]].pack == pack {
			n++
		}
		sources = append(sources, source{order[:n], slices.MinFunc(order[:n], b.compare)})
		order = order[n:]
	}
	slices.SortFunc(sources, func(x, y source) int { return b.compare(x.first, y.first) })

	var downloaded, uploaded atomic.Int64
	var mu sync.Mutex
	buffers := make(chan []byte, repackUploads)
	for range repackUploads {
		buffers <- nil
	}
	// put uploads one pack.
	put := func(items []fetchedBlob) error {
		buf := (<-buffers)[:0]
		defer func() { buffers <- buf }()
		for _, it := range items {
			buf = append(buf, it.data...)
		}
		id := newPackID()
		remoteID, err := m.backend.PutPack(ctx, id, buf)
		if err != nil {
			return fmt.Errorf("upload pack %s: %w", id, err)
		}
		uploaded.Add(int64(len(buf)))
		mu.Lock()
		defer mu.Unlock()
		// If this run does not get to its end, a later gc finds the pack here and removes it.
		if err := m.state.addPack(hsync.PackRef{PackID: id, RemoteID: remoteID, Size: int64(len(buf))}, m.cfg.NowFn().UnixNano()); err != nil {
			return err
		}
		var offset uint32
		for _, it := range items {
			at := &b.list[it.n]
			at.pack, at.offset = int32(len(target)), offset
			offset += at.encLen
		}
		target = append(target, hsync.PackRef{PackID: id, RemoteID: remoteID, Size: int64(len(buf))})
		return nil
	}

	budget := max(4*opt.TargetPackSize, 16<<20) // of what is in memory
	var rest []fetchedBlob                      // too little for a pack so far
	for len(sources) > 0 {
		var ranges []repackRange
		var size int64
		blobs := 0
		for len(sources) > 0 {
			r := b.ranges(sources[0].blobs)
			n := int64(0)
			for _, x := range r {
				n += x.end - x.start
			}
			if size > 0 && size+n > budget {
				break
			}
			ranges = append(ranges, r...)
			size += n
			blobs += len(sources[0].blobs)
			sources = sources[1:]
		}

		items := slices.Grow(rest, blobs)
		if err := parallelEach(ctx, repackDownloads, len(ranges), func(i int) error {
			r := ranges[i]
			p := packs[r.pack]
			data, err := m.backend.GetRange(ctx, p.RemoteID, r.start, r.end-r.start)
			if err != nil {
				return fmt.Errorf("download from pack %s: %w", p.PackID, err)
			}
			if int64(len(data)) != r.end-r.start {
				return fmt.Errorf("pack %s ends before %d", p.PackID, r.end)
			}
			downloaded.Add(int64(len(data)))
			mu.Lock()
			defer mu.Unlock()
			for _, n := range r.blobs {
				at := &b.list[n]
				from := int64(at.offset) - r.start
				items = append(items, fetchedBlob{n, data[from : from+int64(at.encLen)]})
			}
			return nil
		}); err != nil {
			return target, downloaded.Load(), uploaded.Load(), err
		}
		slices.SortFunc(items, func(x, y fetchedBlob) int { return b.compare(x.n, y.n) })

		var full [][]fetchedBlob
		for len(items) > 0 {
			n, size := 0, int64(0)
			for n < len(items) && n < repackPackBlobs && (n == 0 || size+int64(len(items[n].data)) <= opt.TargetPackSize+64*1024) {
				size += int64(len(items[n].data))
				n++
			}
			if n == len(items) && len(sources) > 0 {
				break
			}
			full = append(full, items[:n])
			items = items[n:]
		}
		if err := parallelEach(ctx, repackUploads, len(full), func(i int) error { return put(full[i]) }); err != nil {
			return target, downloaded.Load(), uploaded.Load(), err
		}
		rest = nil
		for _, it := range items {
			rest = append(rest, fetchedBlob{it.n, bytes.Clone(it.data)}) // lets go of what was downloaded with it
		}
	}
	return target, downloaded.Load(), uploaded.Load(), nil
}

// ranges returns what to download for blobs of one pack, which are in the order of their offsets.
func (b *movingBlobs) ranges(blobs []int32) (out []repackRange) {
	first := 0
	for i, n := range blobs {
		at := &b.list[n]
		start, end := int64(at.offset), int64(at.offset)+int64(at.encLen)
		if i > 0 && start-out[len(out)-1].end <= repackMaxGap {
			out[len(out)-1].end = max(out[len(out)-1].end, end)
		} else {
			first = i
			out = append(out, repackRange{pack: at.pack, start: start, end: end})
		}
		out[len(out)-1].blobs = blobs[first : i+1]
	}
	return out
}

// registerMoved tells the sync engine about the new packs with blobs that synced files need, and that the
// old ones are to go. It returns whether there was anything to tell.
func (m *Manager) registerMoved(packs []*repackPack, target []hsync.PackRef, b *movingBlobs, record func(int32) hsync.BlobRecord) (changed bool) {
	live := m.eng.Project().LiveBlobs
	if len(live) > 0 {
		needed := make([]bool, len(target))
		for i := range b.list {
			if at := &b.list[i]; !needed[at.pack] && live[crypto.HashHex(at.hash)] {
				needed[at.pack] = true
			}
		}
		records := make([][]hsync.BlobRecord, len(target))
		for i := range b.list {
			if to := b.list[i].pack; needed[to] {
				records[to] = append(records[to], record(int32(i)))
			}
		}
		for i, blobs := range records {
			if len(blobs) == 0 {
				continue
			}
			slices.SortFunc(blobs, func(x, y hsync.BlobRecord) int { return cmp.Compare(x.PackOffset, y.PackOffset) })
			m.eng.RegisterLocalPack(hsync.PackRecord{
				PackID: target[i].PackID, RemoteID: target[i].RemoteID, Size: target[i].Size, BlobCount: len(blobs),
				CreatedNS: m.cfg.NowFn().UnixNano(), OriginDevice: m.eng.DeviceID(), Blobs: blobs,
			})
			changed = true
		}
	}
	for _, p := range packs {
		if p.synced {
			m.eng.TombstonePack(p.PackID)
			changed = true
		}
	}
	return changed
}

func (m *Manager) removeRepacked(ctx context.Context, opt GCOptions, rep *GCReport, vault *hsync.VaultReader, packs []*repackPack, uploaded int64) error {
	var old []hsync.PackRef
	synced := make(map[string]bool)
	for _, p := range packs {
		if p.synced {
			if _, canHard, _ := m.eng.GCPackSafety(p.PackID, nil); !canHard {
				rep.TombstonedPacks++ // a later gc removes it
				continue
			}
			synced[p.PackID] = true
		}
		old = append(old, p.PackRef)
	}
	// Another machine may have started to use one of them after the vault was read.
	inUse := m.orSynced(vault.Reading(hsync.ReadScope{}, (*hsync.PackUse).Outside), func(id string) bool { return synced[id] })
	removed, err := vault.Remove(ctx, old, opt.Permanent, inUse)
	gone := make(map[string]bool, len(removed))
	freed := -uploaded
	for _, p := range removed {
		gone[p.PackID] = true
		freed += p.Size
		if synced[p.PackID] {
			m.eng.MarkPackHardDeleted(p.PackID)
		}
	}
	rep.HardDeleted += len(removed)
	rep.ReclaimedBytes += max(0, freed)
	if _, ferr := m.forgetPacks(gone); ferr != nil {
		err = errors.Join(err, ferr)
	}
	if err != nil {
		return fmt.Errorf("remove the old packs: %w", err)
	}
	return nil
}

func (m *Manager) refreshSnapshotOnlyTreeHashLocked(folderID string) error {
	rawF, _ := m.state.LoadKV(kvSnapFanoutPfx + folderID)
	if len(rawF) == 0 {
		return nil
	}
	rows, err := m.state.db.Query(
		`SELECT shard_idx, shard_hash FROM snapshot_shards WHERE folder_id = ? ORDER BY shard_idx`,
		folderID,
	)
	if err != nil {
		return err
	}
	var b bytes.Buffer
	for rows.Next() {
		var idx int
		var sh string
		if err := rows.Scan(&idx, &sh); err == nil && sh != "" {
			fmt.Fprintf(&b, "%d:%s\n", idx, sh)
		}
	}
	_ = rows.Close()
	if b.Len() == 0 {
		return nil
	}
	treeHash := crypto.HashHex(crypto.HashBytes(b.Bytes()))
	return m.state.SaveKV(kvLastTreePfx+folderID, []byte(treeHash))
}
