package hsync

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
)

const (
	PrefixBackups     = "backups/"
	PrefixBackupTrees = "trees/"

	// BackupSnapshotVersionInline embeds Entries & Blobs directly in the .bsnap.enc object (<= 1024 entries).
	BackupSnapshotVersionInline uint32 = WireFormatVersion
	// BackupSnapshotVersionMerkle stores content-addressed BLAKE3-bucketed tree shards under trees/<hash>.tree.enc
	// so snapshots of 100K-1M+ files reuse unchanged shards across backups with O(changed shards) upload cost.
	BackupSnapshotVersionMerkle uint32 = 2
	// BackupShardVersionPages is the version of a tree shard with files that use parts of blobs. The
	// root of the snapshot stays at version 2: older versions of hollow list it and refuse to restore
	// it, or to collect garbage, once they see the shard.
	BackupShardVersionPages uint32 = 3
)

// BackupMerkleShardThreshold is the entry count above which PutBackupSnapshot automatically
// switches to Version-2 Merkle-sharded manifests. Exported for deterministic unit testing.
var BackupMerkleShardThreshold = 1024

var (
	backupSnapAAD      = []byte("hollow-sync-backup-snap-v1")
	backupTreeShardAAD = []byte("hollow-sync-backup-tree-v2")
)

// BackupEntry describes one directory, regular file, or symlink captured in an
// immutable point-in-time backup snapshot.
type BackupEntry struct {
	RelPath     string         `json:"p"`
	Kind        meta.InodeKind `json:"k"`
	Mode        uint32         `json:"m"`
	Size        int64          `json:"sz,omitempty"`
	MtimeNS     int64          `json:"mt,omitempty"`
	Target      string         `json:"t,omitempty"`
	ContentHash string         `json:"ch,omitempty"`
	Extents     []ExtentRef    `json:"ext,omitempty"`
}

// BackupTreeShard is one immutable, content-addressed Merkle bucket of BackupEntries
// and the exact subset of BlobRecords they reference.
type BackupTreeShard struct {
	Version uint32                `json:"v"`
	Entries []BackupEntry         `json:"entries"`
	Blobs   map[string]BlobRecord `json:"blobs,omitempty"`
}

// packedTreeShard is a shard of BackupShardVersionPages.
type packedTreeShard struct {
	Version uint32 `json:"v"`
	Data    []byte `json:"data"`
}

// BackupSnapshot is a self-contained, encrypted point-in-time manifest of a
// vault subtree (typically produced by `hollow backup`). Because it embeds
// BlobRecords (inline in V1, or via immutable content-addressed TreeShards in V2),
// any machine with the master key can restore the snapshot directly without replaying journals.
type BackupSnapshot struct {
	Version      uint32                `json:"v"`
	ID           string                `json:"id"`
	FolderID     string                `json:"folder_id,omitempty"`
	RemotePrefix string                `json:"prefix"`
	DeviceID     string                `json:"dev"`
	Policy       string                `json:"policy,omitempty"`
	Note         string                `json:"note,omitempty"`
	CreatedNS    int64                 `json:"ts"`
	TreeHash     string                `json:"tree_hash"`
	FileCount    int                   `json:"files"`
	DirCount     int                   `json:"dirs"`
	TotalBytes   int64                 `json:"bytes"`
	Entries      []BackupEntry         `json:"entries,omitempty"`
	Blobs        map[string]BlobRecord `json:"blobs,omitempty"`
	ShardCount   int                   `json:"shard_count,omitempty"`
	TreeShards   []string              `json:"tree_shards,omitempty"`
}

// BackupSnapshotSummary holds lightweight metadata for listing snapshots.
type BackupSnapshotSummary struct {
	ID           string `json:"id"`
	RemoteID     string `json:"remote_id"`
	FolderID     string `json:"folder_id,omitempty"`
	RemotePrefix string `json:"remote_prefix"`
	DeviceID     string `json:"device_id"`
	Policy       string `json:"policy,omitempty"`
	Note         string `json:"note,omitempty"`
	CreatedNS    int64  `json:"created_ns"`
	TreeHash     string `json:"tree_hash"`
	FileCount    int    `json:"file_count"`
	DirCount     int    `json:"dir_count"`
	TotalBytes   int64  `json:"total_bytes"`
}

func BackupSnapshotObjectPath(snapID string) string {
	clean := strings.Trim(strings.ReplaceAll(snapID, "/", "_"), ".")
	return fmt.Sprintf("%s%s.bsnap.enc", PrefixBackups, clean)
}

func BackupTreeShardObjectPath(shardHash string) string {
	return fmt.Sprintf("%s%s.tree.enc", PrefixBackupTrees, shardHash)
}

// MerkleShardFanout returns the deterministic power-of-2 shard fanout for entryCount (max 512).
// Keeps per-shard size small (~1K-2K entries) so incremental backups rewrite only a tiny fraction
// of the tree with minimal RAM and wire traffic.
func MerkleShardFanout(entryCount int) int {
	if entryCount <= BackupMerkleShardThreshold {
		return 1
	}
	switch {
	case entryCount <= 32768:
		return 16
	case entryCount <= 131072:
		return 64
	case entryCount <= 524288:
		return 256
	default:
		return 512
	}
}

func merkleShardFanout(entryCount int) int { return MerkleShardFanout(entryCount) }

// MerkleShardBucket512 returns the permanent 9-bit bucket index [0, 512) for relPath.
// For any power-of-2 fanout F <= 512, bucket512 & (F-1) equals MerkleShardBucket(relPath, F).
func MerkleShardBucket512(relPath string) int {
	h := crypto.HashBytes([]byte(relPath))
	return int(binary.LittleEndian.Uint32(h[:4]) & 511)
}

// MerkleShardBucket maps relPath into [0, fanout) for a power-of-2 fanout.
func MerkleShardBucket(relPath string, fanout int) int {
	h := crypto.HashBytes([]byte(relPath))
	return int(binary.LittleEndian.Uint32(h[:4]) & uint32(fanout-1))
}

func merkleShardBucket(relPath string, fanout int) int { return MerkleShardBucket(relPath, fanout) }

// EncodeBackupTreeShard serializes, hashes, and encrypts one immutable Merkle tree shard. Only
// shards that need it get the newer version, so that all others keep their hash and stay readable
// for older versions of hollow.
func EncodeBackupTreeShard(masterKey [32]byte, shard *BackupTreeShard) (shardHash string, enc []byte, err error) {
	var raw []byte
	if shard.hasPartialExtents() {
		shard.Version = BackupShardVersionPages
		data, perr := packShard(shard)
		if perr != nil {
			return "", nil, perr
		}
		raw, err = json.Marshal(packedTreeShard{Version: shard.Version, Data: data})
	} else {
		shard.Version = BackupSnapshotVersionMerkle
		raw, err = json.Marshal(shard)
	}
	if err != nil {
		return "", nil, err
	}
	shardHash = crypto.HashHex(crypto.HashBytes(raw))
	enc, err = crypto.EncryptEnvelope(masterKey, backupTreeShardAAD, raw)
	if err != nil {
		return "", nil, err
	}
	return shardHash, enc, nil
}

func encodeBackupTreeShard(masterKey [32]byte, shard *BackupTreeShard) (string, []byte, error) {
	return EncodeBackupTreeShard(masterKey, shard)
}

// PutBackupSnapshotMerkleRoot uploads a pre-sharded V2 Merkle backup snapshot root manifest
// after all referenced tree shards have already been uploaded under trees/<hash>.tree.enc.
func PutBackupSnapshotMerkleRoot(ctx context.Context, st ObjectStore, masterKey [32]byte, snap *BackupSnapshot) (string, error) {
	root := BackupSnapshot{
		Version:      BackupSnapshotVersionMerkle,
		ID:           snap.ID,
		FolderID:     snap.FolderID,
		RemotePrefix: snap.RemotePrefix,
		DeviceID:     snap.DeviceID,
		Policy:       snap.Policy,
		Note:         snap.Note,
		CreatedNS:    snap.CreatedNS,
		TreeHash:     snap.TreeHash,
		FileCount:    snap.FileCount,
		DirCount:     snap.DirCount,
		TotalBytes:   snap.TotalBytes,
		ShardCount:   snap.ShardCount,
		TreeShards:   snap.TreeShards,
	}
	encRoot, err := EncodeBackupSnapshot(masterKey, &root)
	if err != nil {
		return "", err
	}
	return st.PutObject(ctx, BackupSnapshotObjectPath(snap.ID), encRoot)
}

// DecodeBackupTreeShard decrypts, verifies content hash, and decodes one V2 Merkle tree shard.
func DecodeBackupTreeShard(masterKey [32]byte, expectedHash string, enc []byte) (*BackupTreeShard, error) {
	return decodeBackupTreeShard(masterKey, expectedHash, enc)
}

func decodeBackupTreeShard(masterKey [32]byte, expectedHash string, enc []byte) (*BackupTreeShard, error) {
	raw, err := crypto.DecryptEnvelope(masterKey, backupTreeShardAAD, enc)
	if err != nil {
		return nil, err
	}
	if expectedHash != "" {
		gotHash := crypto.HashHex(crypto.HashBytes(raw))
		if gotHash != expectedHash {
			return nil, fmt.Errorf("backup tree shard hash mismatch: want %s got %s", expectedHash, gotHash)
		}
	}
	var shard struct {
		BackupTreeShard
		Data []byte `json:"data"`
	}
	if err := json.Unmarshal(raw, &shard); err != nil {
		return nil, fmt.Errorf("decode backup tree shard: %w", err)
	}
	switch shard.Version {
	case BackupSnapshotVersionMerkle:
		return &shard.BackupTreeShard, nil
	case BackupShardVersionPages:
		sh, err := unpackShard(shard.Data)
		if err != nil {
			return nil, fmt.Errorf("decode backup tree shard: %w", err)
		}
		return sh, nil
	}
	return nil, fmt.Errorf("unsupported backup tree shard version %d", shard.Version)
}

func EncodeBackupSnapshot(masterKey [32]byte, snap *BackupSnapshot) ([]byte, error) {
	if snap.Version == 0 {
		snap.Version = BackupSnapshotVersionInline
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	return crypto.EncryptEnvelope(masterKey, backupSnapAAD, raw)
}

func DecodeBackupSnapshot(masterKey [32]byte, enc []byte) (*BackupSnapshot, error) {
	raw, err := crypto.DecryptEnvelope(masterKey, backupSnapAAD, enc)
	if err != nil {
		return nil, err
	}
	var snap BackupSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("decode backup snapshot: %w", err)
	}
	if snap.Version != BackupSnapshotVersionInline && snap.Version != BackupSnapshotVersionMerkle {
		return nil, fmt.Errorf("unsupported backup snapshot version %d", snap.Version)
	}
	return &snap, nil
}

// PutBackupSnapshot encrypts and uploads a backup snapshot manifest to the sync store.
// Snapshots with <= BackupMerkleShardThreshold entries are written inline (V1);
// larger snapshots automatically partition entries into content-addressed Merkle tree shards (V2)
// so unchanged shards are deduplicated across incremental snapshots.
func PutBackupSnapshot(ctx context.Context, st ObjectStore, masterKey [32]byte, snap *BackupSnapshot) (string, error) {
	if len(snap.Entries) <= BackupMerkleShardThreshold && !partialExtents(snap.Entries, snap.Blobs) {
		cp := *snap
		cp.Version = BackupSnapshotVersionInline
		cp.ShardCount = 0
		cp.TreeShards = nil
		enc, err := EncodeBackupSnapshot(masterKey, &cp)
		if err != nil {
			return "", err
		}
		return st.PutObject(ctx, BackupSnapshotObjectPath(snap.ID), enc)
	}

	fanout := merkleShardFanout(len(snap.Entries))
	buckets := make([][]BackupEntry, fanout)
	for _, ent := range snap.Entries {
		b := merkleShardBucket(ent.RelPath, fanout)
		buckets[b] = append(buckets[b], ent)
	}

	type encodedShard struct {
		hash string
		path string
		enc  []byte
	}
	shards := make([]encodedShard, 0, fanout)
	shardHashes := make([]string, 0, fanout)

	for _, ents := range buckets {
		if len(ents) == 0 {
			continue
		}
		sort.Slice(ents, func(i, j int) bool { return ents[i].RelPath < ents[j].RelPath })
		subBlobs := make(map[string]BlobRecord)
		for _, ent := range ents {
			for _, ex := range ent.Extents {
				if ex.BlobHash == "" {
					continue
				}
				if br, ok := snap.Blobs[ex.BlobHash]; ok {
					subBlobs[ex.BlobHash] = br
				}
			}
		}
		sHash, enc, err := encodeBackupTreeShard(masterKey, &BackupTreeShard{
			Version: BackupSnapshotVersionMerkle,
			Entries: ents,
			Blobs:   subBlobs,
		})
		if err != nil {
			return "", fmt.Errorf("encode backup tree shard: %w", err)
		}
		shardHashes = append(shardHashes, sHash)
		shards = append(shards, encodedShard{
			hash: sHash,
			path: BackupTreeShardObjectPath(sHash),
			enc:  enc,
		})
	}

	// Single ListObjects call discovers all already-uploaded shards so incremental snapshots
	// upload ONLY mutated shards!
	existingObjs, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return "", fmt.Errorf("list existing backup tree shards: %w", err)
	}
	existing := make(map[string]bool, len(existingObjs))
	for _, o := range existingObjs {
		existing[o.Path] = true
	}

	var toUpload []encodedShard
	for _, s := range shards {
		if !existing[s.path] {
			toUpload = append(toUpload, s)
		}
	}

	// Upload all missing shards concurrently BEFORE committing the root .bsnap.enc manifest.
	if len(toUpload) > 0 {
		workers := min(8, len(toUpload))
		uctx, cancel := context.WithCancel(ctx)
		defer cancel()
		jobs := make(chan encodedShard, len(toUpload))
		for _, s := range toUpload {
			jobs <- s
		}
		close(jobs)

		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for s := range jobs {
					if uctx.Err() != nil {
						return
					}
					if _, perr := st.PutObject(uctx, s.path, s.enc); perr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("upload backup tree shard %s: %w", s.hash, perr)
							cancel()
						}
						errMu.Unlock()
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return "", firstErr
		}
	}

	root := BackupSnapshot{
		Version:      BackupSnapshotVersionMerkle,
		ID:           snap.ID,
		FolderID:     snap.FolderID,
		RemotePrefix: snap.RemotePrefix,
		DeviceID:     snap.DeviceID,
		Policy:       snap.Policy,
		Note:         snap.Note,
		CreatedNS:    snap.CreatedNS,
		TreeHash:     snap.TreeHash,
		FileCount:    snap.FileCount,
		DirCount:     snap.DirCount,
		TotalBytes:   snap.TotalBytes,
		ShardCount:   fanout,
		TreeShards:   shardHashes,
	}
	encRoot, err := EncodeBackupSnapshot(masterKey, &root)
	if err != nil {
		return "", err
	}
	return st.PutObject(ctx, BackupSnapshotObjectPath(snap.ID), encRoot)
}

// BackupSnapshotRef is a zero-GET directory entry derived solely from listing backups/*.bsnap.enc.
type BackupSnapshotRef struct {
	ID       string
	RemoteID string
	ModTime  time.Time
}

// dedupLatestBackupObjects handles backends (such as Google Drive) where two versions of the same
// backups/<id>.bsnap.enc object can briefly coexist during atomic snapshot rewrite, selecting the newest one.
func dedupLatestBackupObjects(objs []CloudObject) []CloudObject {
	byPath := make(map[string]CloudObject, len(objs))
	for _, o := range objs {
		if !strings.HasSuffix(o.Path, ".bsnap.enc") {
			continue
		}
		prev, ok := byPath[o.Path]
		if !ok || o.ModTime.After(prev.ModTime) || (o.ModTime.Equal(prev.ModTime) && o.RemoteID > prev.RemoteID) {
			byPath[o.Path] = o
		}
	}
	out := make([]CloudObject, 0, len(byPath))
	for _, o := range byPath {
		out = append(out, o)
	}
	return out
}

// ReplaceBackupSnapshot uploads an updated backup snapshot (inline V1 or V2 Merkle root)
// and deletes oldRemoteID ONLY IF newRemoteID != oldRemoteID (handles both Google Drive
// duplicate-ID replacement and LocalDir atomic in-place overwrite cleanly).
func ReplaceBackupSnapshot(ctx context.Context, st ObjectStore, masterKey [32]byte, oldRemoteID string, snap *BackupSnapshot) (string, error) {
	var (
		newRID string
		err    error
	)
	if snap.Version == BackupSnapshotVersionMerkle && len(snap.TreeShards) > 0 && len(snap.Entries) == 0 {
		newRID, err = PutBackupSnapshotMerkleRoot(ctx, st, masterKey, snap)
	} else {
		newRID, err = PutBackupSnapshot(ctx, st, masterKey, snap)
	}
	if err != nil {
		return "", err
	}
	if oldRemoteID != "" && newRID != oldRemoteID {
		_ = st.DeleteObject(ctx, oldRemoteID)
	}
	return newRID, nil
}

// ListBackupSnapshotRefs returns all backup snapshot IDs and remote IDs in a single ListObjects call
// (0 object downloads), sorted newest first by ModTime/ID.
func ListBackupSnapshotRefs(ctx context.Context, st ObjectStore) ([]BackupSnapshotRef, error) {
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, err
	}
	deduped := dedupLatestBackupObjects(objs)
	out := make([]BackupSnapshotRef, 0, len(deduped))
	for _, o := range deduped {
		rel := strings.TrimPrefix(o.Path, PrefixBackups)
		id := strings.TrimSuffix(rel, ".bsnap.enc")
		if id == "" || strings.Contains(id, "/") {
			continue
		}
		out = append(out, BackupSnapshotRef{
			ID:       id,
			RemoteID: o.RemoteID,
			ModTime:  o.ModTime,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].ModTime.Equal(out[j].ModTime) {
			return out[i].ModTime.After(out[j].ModTime)
		}
		return out[i].ID > out[j].ID
	})
	return out, nil
}

// ListBackupSnapshots lists and decrypts all backup snapshot roots in the vault in parallel, sorted newest first.
// For Version-2 Merkle-sharded snapshots, this reads only the tiny root manifests (0 shard downloads).
func ListBackupSnapshots(ctx context.Context, st ObjectStore, masterKey [32]byte) ([]BackupSnapshotSummary, error) {
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, err
	}
	snapObjs := dedupLatestBackupObjects(objs)
	if len(snapObjs) == 0 {
		return nil, nil
	}

	out := make([]BackupSnapshotSummary, len(snapObjs))
	workers := min(8, len(snapObjs))
	dctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, len(snapObjs))
	for i := range snapObjs {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if dctx.Err() != nil {
					return
				}
				o := snapObjs[idx]
				enc, gerr := st.GetObject(dctx, o.RemoteID)
				if gerr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("read backup snapshot %s: %w", o.Path, gerr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				snap, derr := DecodeBackupSnapshot(masterKey, enc)
				if derr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("decrypt backup snapshot %s: %w", o.Path, derr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				out[idx] = BackupSnapshotSummary{
					ID:           snap.ID,
					RemoteID:     o.RemoteID,
					FolderID:     snap.FolderID,
					RemotePrefix: snap.RemotePrefix,
					DeviceID:     snap.DeviceID,
					Policy:       snap.Policy,
					Note:         snap.Note,
					CreatedNS:    snap.CreatedNS,
					TreeHash:     snap.TreeHash,
					FileCount:    snap.FileCount,
					DirCount:     snap.DirCount,
					TotalBytes:   snap.TotalBytes,
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedNS != out[j].CreatedNS {
			return out[i].CreatedNS > out[j].CreatedNS
		}
		return out[i].ID > out[j].ID
	})
	return out, nil
}

// hydrateMerkleSnapshot downloads and merges all V2 TreeShards into snap.Entries and snap.Blobs.
func hydrateMerkleSnapshot(ctx context.Context, st ObjectStore, masterKey [32]byte, snap *BackupSnapshot) error {
	if snap.Version != BackupSnapshotVersionMerkle || len(snap.TreeShards) == 0 {
		return nil
	}
	treeObjs, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return fmt.Errorf("list backup tree shards: %w", err)
	}
	remoteByPath := make(map[string]string, len(treeObjs))
	for _, o := range treeObjs {
		remoteByPath[o.Path] = o.RemoteID
	}

	shards := make([]*BackupTreeShard, len(snap.TreeShards))
	workers := min(8, len(snap.TreeShards))
	dctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type job struct {
		idx      int
		hash     string
		remoteID string
	}
	jobs := make(chan job, len(snap.TreeShards))
	for i, h := range snap.TreeShards {
		rid, ok := remoteByPath[BackupTreeShardObjectPath(h)]
		if !ok {
			return fmt.Errorf("backup snapshot %s: missing tree shard %s", snap.ID, h)
		}
		jobs <- job{idx: i, hash: h, remoteID: rid}
	}
	close(jobs)

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if dctx.Err() != nil {
					return
				}
				enc, gerr := st.GetObject(dctx, j.remoteID)
				if gerr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("read backup tree shard %s: %w", j.hash, gerr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				sh, derr := decodeBackupTreeShard(masterKey, j.hash, enc)
				if derr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("decode backup tree shard %s: %w", j.hash, derr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				shards[j.idx] = sh
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	totalEntries := 0
	for _, sh := range shards {
		totalEntries += len(sh.Entries)
	}
	entries := make([]BackupEntry, 0, totalEntries)
	blobs := make(map[string]BlobRecord)
	for _, sh := range shards {
		entries = append(entries, sh.Entries...)
		for h, br := range sh.Blobs {
			blobs[h] = br
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].RelPath < entries[j].RelPath })
	snap.Entries = entries
	snap.Blobs = blobs
	return nil
}

// GetBackupSnapshotByRemoteID fetches, decrypts, and (for V2 Merkle-sharded snapshots) hydrates a
// backup snapshot directly from its known RemoteID (0 extra ListObjects calls).
func GetBackupSnapshotByRemoteID(ctx context.Context, st ObjectStore, masterKey [32]byte, remoteID string) (*BackupSnapshot, error) {
	enc, err := st.GetObject(ctx, remoteID)
	if err != nil {
		return nil, err
	}
	snap, err := DecodeBackupSnapshot(masterKey, enc)
	if err != nil {
		return nil, err
	}
	if snap.Version == BackupSnapshotVersionMerkle {
		if herr := hydrateMerkleSnapshot(ctx, st, masterKey, snap); herr != nil {
			return nil, herr
		}
	}
	return snap, nil
}

// StreamBackupSnapshot locates a backup snapshot (by explicit snapID, or newest when snapID is ""
// or "latest", optionally filtered by prefix) and streams its entries/blobs to fn one shard at a
// time using a bounded concurrent fetcher (O(workers * 1-shard) RAM even on 1M+ file snapshots).
func StreamBackupSnapshot(
	ctx context.Context,
	st ObjectStore,
	masterKey [32]byte,
	snapID string,
	prefix string,
	fn func(shardIdx, totalShards int, shard *BackupTreeShard) error,
) (*BackupSnapshot, error) {
	var targetRemoteID string
	if snapID == "" || snapID == "latest" {
		if prefix != "" {
			snaps, err := ListBackupSnapshots(ctx, st, masterKey)
			if err != nil {
				return nil, err
			}
			cleanPfx := strings.TrimSuffix(prefix, "/")
			for _, s := range snaps {
				if strings.TrimSuffix(s.RemotePrefix, "/") == cleanPfx {
					targetRemoteID = s.RemoteID
					snapID = s.ID
					break
				}
			}
			if targetRemoteID == "" {
				return nil, fmt.Errorf("no backup snapshot found for prefix %q", prefix)
			}
		} else {
			refs, err := ListBackupSnapshotRefs(ctx, st)
			if err != nil {
				return nil, err
			}
			if len(refs) == 0 {
				return nil, fmt.Errorf("no backup snapshots found in vault")
			}
			targetRemoteID = refs[0].RemoteID
			snapID = refs[0].ID
		}
	} else {
		want := BackupSnapshotObjectPath(snapID)
		objs, err := st.ListObjects(ctx, PrefixBackups)
		if err != nil {
			return nil, err
		}
		for _, o := range dedupLatestBackupObjects(objs) {
			if o.Path == want {
				targetRemoteID = o.RemoteID
				break
			}
		}
		if targetRemoteID == "" {
			return nil, fmt.Errorf("backup snapshot %q not found", snapID)
		}
	}

	enc, err := st.GetObject(ctx, targetRemoteID)
	if err != nil {
		return nil, err
	}
	snap, err := DecodeBackupSnapshot(masterKey, enc)
	if err != nil {
		return nil, err
	}

	if snap.Version != BackupSnapshotVersionMerkle {
		sh := &BackupTreeShard{
			Version: snap.Version,
			Entries: snap.Entries,
			Blobs:   snap.Blobs,
		}
		if err := fn(0, 1, sh); err != nil {
			return nil, err
		}
		return snap, nil
	}

	totalShards := len(snap.TreeShards)
	if totalShards == 0 {
		return snap, nil
	}

	treeObjs, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return nil, fmt.Errorf("list backup tree shards: %w", err)
	}
	remoteByPath := make(map[string]string, len(treeObjs))
	for _, o := range treeObjs {
		remoteByPath[o.Path] = o.RemoteID
	}

	type fetchJob struct {
		idx      int
		hash     string
		remoteID string
	}
	type fetchRes struct {
		idx   int
		shard *BackupTreeShard
		err   error
	}

	// Validate all referenced shards exist before launching workers so workers own results exclusively.
	plan := make([]fetchJob, totalShards)
	for i, h := range snap.TreeShards {
		rid, ok := remoteByPath[BackupTreeShardObjectPath(h)]
		if !ok {
			return nil, fmt.Errorf("backup snapshot %s: missing tree shard %s", snap.ID, h)
		}
		plan[i] = fetchJob{idx: i, hash: h, remoteID: rid}
	}

	workers := min(8, totalShards)
	fctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan fetchJob, workers)
	results := make(chan fetchRes, workers)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if fctx.Err() != nil {
					return
				}
				rawEnc, gerr := st.GetObject(fctx, j.remoteID)
				if gerr != nil {
					select {
					case results <- fetchRes{idx: j.idx, err: fmt.Errorf("read backup tree shard %s: %w", j.hash, gerr)}:
					case <-fctx.Done():
					}
					return
				}
				sh, derr := decodeBackupTreeShard(masterKey, j.hash, rawEnc)
				if derr != nil {
					select {
					case results <- fetchRes{idx: j.idx, err: fmt.Errorf("decode backup tree shard %s: %w", j.hash, derr)}:
					case <-fctx.Done():
					}
					return
				}
				select {
				case results <- fetchRes{idx: j.idx, shard: sh}:
				case <-fctx.Done():
				}
			}
		}()
	}

	// Feed jobs asynchronously and close results once all workers exit (deadlock-free on early cancel).
	var feedWG sync.WaitGroup
	feedWG.Add(1)
	go func() {
		defer feedWG.Done()
		defer close(jobs)
		for _, j := range plan {
			select {
			case jobs <- j:
			case <-fctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	var firstErr error
	for res := range results {
		if res.err != nil {
			if firstErr == nil {
				firstErr = res.err
				cancel()
			}
			continue
		}
		if firstErr == nil {
			if cerr := fn(res.idx, totalShards, res.shard); cerr != nil {
				firstErr = cerr
				cancel()
			}
		}
	}
	cancel()
	feedWG.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return snap, nil
}

// GetBackupSnapshot fetches, decrypts, and (for V2 Merkle-sharded snapshots) hydrates a backup snapshot by ID.
func GetBackupSnapshot(ctx context.Context, st ObjectStore, masterKey [32]byte, snapID string) (*BackupSnapshot, string, error) {
	want := BackupSnapshotObjectPath(snapID)
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, "", err
	}
	for _, o := range dedupLatestBackupObjects(objs) {
		if o.Path == want {
			snap, gerr := GetBackupSnapshotByRemoteID(ctx, st, masterKey, o.RemoteID)
			if gerr != nil {
				return nil, "", gerr
			}
			return snap, o.RemoteID, nil
		}
	}
	return nil, "", fmt.Errorf("backup snapshot %q not found", snapID)
}

// DeleteBackupSnapshot removes all copies of a backup snapshot manifest from the vault so GC can reclaim its blobs.
func DeleteBackupSnapshot(ctx context.Context, st ObjectStore, snapID string) error {
	want := BackupSnapshotObjectPath(snapID)
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return err
	}
	found := false
	for _, o := range objs {
		if o.Path == want {
			found = true
			if derr := st.DeleteObject(ctx, o.RemoteID); derr != nil {
				return derr
			}
		}
	}
	if !found {
		return fmt.Errorf("backup snapshot %q not found", snapID)
	}
	return nil
}

// CollectBackupSnapshotBlobs returns the union of all blob hashes referenced by every
// live backup snapshot (both V1 inline and V2 Merkle-sharded) in the vault so multi-device
// GC never deletes packs needed for restore. Shared V2 tree shards are fetched at most once.
func CollectBackupSnapshotBlobs(ctx context.Context, st ObjectStore, masterKey [32]byte) (map[string]bool, error) {
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, err
	}
	pinned := make(map[string]bool)
	uniqueShards := make(map[string]bool)

	for _, o := range objs {
		if !strings.HasSuffix(o.Path, ".bsnap.enc") {
			continue
		}
		enc, gerr := st.GetObject(ctx, o.RemoteID)
		if gerr != nil {
			return nil, fmt.Errorf("read backup snapshot %s for GC: %w", o.Path, gerr)
		}
		snap, derr := DecodeBackupSnapshot(masterKey, enc)
		if derr != nil {
			return nil, fmt.Errorf("decode backup snapshot %s for GC: %w", o.Path, derr)
		}
		for h := range snap.Blobs {
			pinned[h] = true
		}
		for _, ent := range snap.Entries {
			for _, ex := range ent.Extents {
				if ex.BlobHash != "" {
					pinned[ex.BlobHash] = true
				}
			}
		}
		if snap.Version == BackupSnapshotVersionMerkle {
			for _, sh := range snap.TreeShards {
				uniqueShards[sh] = true
			}
		}
	}

	if len(uniqueShards) == 0 {
		return pinned, nil
	}

	treeObjs, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return nil, fmt.Errorf("list backup tree shards for GC: %w", err)
	}
	remoteByPath := make(map[string]string, len(treeObjs))
	for _, o := range treeObjs {
		remoteByPath[o.Path] = o.RemoteID
	}

	shardList := make([]string, 0, len(uniqueShards))
	for sh := range uniqueShards {
		shardList = append(shardList, sh)
	}
	sort.Strings(shardList)

	workers := min(8, len(shardList))
	dctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan string, len(shardList))
	for _, sh := range shardList {
		jobs <- sh
	}
	close(jobs)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sh := range jobs {
				if dctx.Err() != nil {
					return
				}
				rid, ok := remoteByPath[BackupTreeShardObjectPath(sh)]
				if !ok {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("gc: missing backup tree shard %s", sh)
						cancel()
					}
					mu.Unlock()
					return
				}
				enc, gerr := st.GetObject(dctx, rid)
				if gerr != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("gc: read backup tree shard %s: %w", sh, gerr)
						cancel()
					}
					mu.Unlock()
					return
				}
				shard, derr := decodeBackupTreeShard(masterKey, sh, enc)
				if derr != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("gc: decode backup tree shard %s: %w", sh, derr)
						cancel()
					}
					mu.Unlock()
					return
				}
				mu.Lock()
				for h := range shard.Blobs {
					pinned[h] = true
				}
				for _, ent := range shard.Entries {
					for _, ex := range ent.Extents {
						if ex.BlobHash != "" {
							pinned[ex.BlobHash] = true
						}
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return pinned, nil
}

// PruneUnreferencedBackupTrees removes orphaned V2 tree shard objects under trees/
// that are no longer referenced by any live backup snapshot and are older than grace.
func PruneUnreferencedBackupTrees(ctx context.Context, st ObjectStore, masterKey [32]byte, grace time.Duration) (int, error) {
	treeObjs, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return 0, err
	}
	if len(treeObjs) == 0 {
		return 0, nil
	}
	snapObjs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return 0, err
	}
	var liveSnaps []CloudObject
	for _, o := range snapObjs {
		if strings.HasSuffix(o.Path, ".bsnap.enc") {
			liveSnaps = append(liveSnaps, o)
		}
	}

	referenced := make(map[string]bool)
	if len(liveSnaps) > 0 {
		var refMu sync.Mutex
		var readErr error
		rctx, rcancel := context.WithCancel(ctx)
		defer rcancel()
		ch := make(chan CloudObject, len(liveSnaps))
		for _, o := range liveSnaps {
			ch <- o
		}
		close(ch)
		workers := min(16, len(liveSnaps))
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for o := range ch {
					if rctx.Err() != nil {
						return
					}
					enc, gerr := st.GetObject(rctx, o.RemoteID)
					if gerr != nil {
						refMu.Lock()
						if readErr == nil {
							readErr = fmt.Errorf("read backup snapshot %s for tree pruning: %w", o.Path, gerr)
							rcancel()
						}
						refMu.Unlock()
						return
					}
					snap, derr := DecodeBackupSnapshot(masterKey, enc)
					if derr != nil {
						refMu.Lock()
						if readErr == nil {
							readErr = fmt.Errorf("decode backup snapshot %s for tree pruning: %w", o.Path, derr)
							rcancel()
						}
						refMu.Unlock()
						return
					}
					refMu.Lock()
					for _, sh := range snap.TreeShards {
						referenced[BackupTreeShardObjectPath(sh)] = true
					}
					refMu.Unlock()
				}
			}()
		}
		wg.Wait()
		if readErr != nil {
			return 0, readErr
		}
	}

	now := time.Now()
	var deadTrees []CloudObject
	for _, o := range treeObjs {
		if !strings.HasSuffix(o.Path, ".tree.enc") || referenced[o.Path] {
			continue
		}
		if grace > 0 && !o.ModTime.IsZero() && now.Sub(o.ModTime) < grace {
			continue
		}
		deadTrees = append(deadTrees, o)
	}
	if len(deadTrees) == 0 {
		return 0, nil
	}

	var pruned atomic.Int64
	delCh := make(chan CloudObject, len(deadTrees))
	for _, o := range deadTrees {
		delCh <- o
	}
	close(delCh)
	workers := min(16, len(deadTrees))
	var delWG sync.WaitGroup
	for w := 0; w < workers; w++ {
		delWG.Add(1)
		go func() {
			defer delWG.Done()
			for o := range delCh {
				if ctx.Err() != nil {
					return
				}
				if derr := st.DeleteObject(ctx, o.RemoteID); derr == nil {
					pruned.Add(1)
				}
			}
		}()
	}
	delWG.Wait()
	return int(pruned.Load()), nil
}

// LoadedBackupSnapshot bundles a decoded backup snapshot root with its cloud RemoteID
// for GC/defrag inspection and atomic manifest rewriting.
type LoadedBackupSnapshot struct {
	RemoteID string
	Snap     *BackupSnapshot
}

// LoadAllBackupSnapshotsForDefrag loads all live backup snapshot roots (sorted newest first)
// and fetches every unique V2 Merkle tree shard at most once in parallel.
func LoadAllBackupSnapshotsForDefrag(ctx context.Context, st ObjectStore, masterKey [32]byte) ([]LoadedBackupSnapshot, map[string]*BackupTreeShard, error) {
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, nil, err
	}
	snapObjs := dedupLatestBackupObjects(objs)
	if len(snapObjs) == 0 {
		return nil, map[string]*BackupTreeShard{}, nil
	}

	loaded := make([]LoadedBackupSnapshot, len(snapObjs))
	workers := min(8, len(snapObjs))
	dctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, len(snapObjs))
	for i := range snapObjs {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if dctx.Err() != nil {
					return
				}
				o := snapObjs[idx]
				enc, gerr := st.GetObject(dctx, o.RemoteID)
				if gerr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("read backup snapshot %s: %w", o.Path, gerr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				sn, derr := DecodeBackupSnapshot(masterKey, enc)
				if derr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("decode backup snapshot %s: %w", o.Path, derr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				loaded[idx] = LoadedBackupSnapshot{RemoteID: o.RemoteID, Snap: sn}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, nil, firstErr
	}

	sort.Slice(loaded, func(i, j int) bool {
		if loaded[i].Snap.CreatedNS != loaded[j].Snap.CreatedNS {
			return loaded[i].Snap.CreatedNS > loaded[j].Snap.CreatedNS
		}
		return loaded[i].Snap.ID > loaded[j].Snap.ID
	})

	uniqueShards := make(map[string]bool)
	for _, ls := range loaded {
		if ls.Snap.Version == BackupSnapshotVersionMerkle {
			for _, sh := range ls.Snap.TreeShards {
				uniqueShards[sh] = true
			}
		}
	}
	shards := make(map[string]*BackupTreeShard, len(uniqueShards))
	if len(uniqueShards) == 0 {
		return loaded, shards, nil
	}

	treeObjs, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return nil, nil, fmt.Errorf("list backup tree shards: %w", err)
	}
	remoteByPath := make(map[string]string, len(treeObjs))
	for _, o := range treeObjs {
		remoteByPath[o.Path] = o.RemoteID
	}

	shardList := make([]string, 0, len(uniqueShards))
	for sh := range uniqueShards {
		shardList = append(shardList, sh)
	}
	sort.Strings(shardList)

	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	sjobs := make(chan string, len(shardList))
	for _, sh := range shardList {
		sjobs <- sh
	}
	close(sjobs)

	var swg sync.WaitGroup
	var smu sync.Mutex
	var sErr error
	sWorkers := min(8, len(shardList))
	for w := 0; w < sWorkers; w++ {
		swg.Add(1)
		go func() {
			defer swg.Done()
			for sh := range sjobs {
				if sctx.Err() != nil {
					return
				}
				rid, ok := remoteByPath[BackupTreeShardObjectPath(sh)]
				if !ok {
					smu.Lock()
					if sErr == nil {
						sErr = fmt.Errorf("missing backup tree shard %s", sh)
						scancel()
					}
					smu.Unlock()
					return
				}
				enc, gerr := st.GetObject(sctx, rid)
				if gerr != nil {
					smu.Lock()
					if sErr == nil {
						sErr = fmt.Errorf("read backup tree shard %s: %w", sh, gerr)
						scancel()
					}
					smu.Unlock()
					return
				}
				dec, derr := decodeBackupTreeShard(masterKey, sh, enc)
				if derr != nil {
					smu.Lock()
					if sErr == nil {
						sErr = fmt.Errorf("decode backup tree shard %s: %w", sh, derr)
						scancel()
					}
					smu.Unlock()
					return
				}
				smu.Lock()
				shards[sh] = dec
				smu.Unlock()
			}
		}()
	}
	swg.Wait()
	if sErr != nil {
		return nil, nil, sErr
	}
	return loaded, shards, nil
}
