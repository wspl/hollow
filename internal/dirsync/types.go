package dirsync

import (
	"errors"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

// Mode selects how a native local directory synchronizes with a vault subpath.
type Mode string

const (
	// ModeBidirectional keeps LocalDir and RemotePrefix in full two-way CRDT sync.
	ModeBidirectional Mode = "bidirectional"
	// ModeBackup pushes LocalDir -> RemotePrefix one-way only; LocalDir is never modified.
	ModeBackup Mode = "backup"
)

// BackupPolicy controls how local deletions behave in ModeBackup.
type BackupPolicy string

const (
	// PolicyMirror propagates local deletions to the live cloud tree (pair with AutoSnapshot for history).
	PolicyMirror BackupPolicy = "mirror"
	// PolicyAppendOnly never deletes cloud files even if they are deleted locally.
	PolicyAppendOnly BackupPolicy = "append-only"
)

const stagingDirName = ".hollow-sync-tmp"

// FolderConfig configures one local directory <-> vault subpath mapping.
type FolderConfig struct {
	ID               string       `json:"id"`
	LocalDir         string       `json:"local_dir"`
	RemotePrefix     string       `json:"remote_prefix"`
	Mode             Mode         `json:"mode"`
	BackupPolicy     BackupPolicy `json:"backup_policy,omitempty"`
	AutoSnapshot     bool         `json:"auto_snapshot,omitempty"`
	SnapshotOnly     bool         `json:"snapshot_only,omitempty"`     // bypass CRDT; stream directly to SQLite + V2 Merkle snapshots (<100 MiB RAM at 1M files)
	SQLiteConsistent *bool        `json:"sqlite_consistent,omitempty"` // default true for ModeBackup
	PreHook          string       `json:"pre_hook,omitempty"`
	PostHook         string       `json:"post_hook,omitempty"`
	IgnoreDefaults   bool         `json:"ignore_defaults,omitempty"`
	ExtraIgnore      []string     `json:"extra_ignore,omitempty"`
}

// UseSQLiteConsistent reports whether live SQLite databases in this folder should be
// backed up in a consistent state (default true for ModeBackup, false for bidirectional).
func (fc FolderConfig) UseSQLiteConsistent() bool {
	if fc.Mode != ModeBackup {
		return false
	}
	if fc.SQLiteConsistent == nil {
		return true
	}
	return *fc.SQLiteConsistent
}

func (fc *FolderConfig) Normalize() error {
	if strings.TrimSpace(fc.LocalDir) == "" {
		return errors.New("local_dir is required")
	}
	abs, err := filepath.Abs(fc.LocalDir)
	if err != nil {
		return fmt.Errorf("resolve local_dir %q: %w", fc.LocalDir, err)
	}
	fc.LocalDir = filepath.Clean(abs)

	pfx, err := NormalizeRemotePrefix(fc.RemotePrefix)
	if err != nil {
		return err
	}
	fc.RemotePrefix = pfx

	switch fc.Mode {
	case "", ModeBidirectional:
		fc.Mode = ModeBidirectional
		if fc.SnapshotOnly {
			return errors.New("snapshot_only is only valid for backup folders")
		}
	case ModeBackup:
		if fc.BackupPolicy == "" {
			fc.BackupPolicy = PolicyMirror
		}
		if fc.BackupPolicy != PolicyMirror && fc.BackupPolicy != PolicyAppendOnly {
			return fmt.Errorf("invalid backup_policy %q (expected mirror or append-only)", fc.BackupPolicy)
		}
		if fc.SnapshotOnly {
			fc.AutoSnapshot = true
		}
	default:
		return fmt.Errorf("invalid mode %q (expected bidirectional or backup)", fc.Mode)
	}

	if strings.TrimSpace(fc.ID) == "" {
		base := strings.Trim(strings.ReplaceAll(strings.TrimPrefix(fc.RemotePrefix, "/"), "/", "-"), "-")
		if base == "" {
			base = filepath.Base(fc.LocalDir)
		}
		if base == "" || base == "." || base == "/" {
			base = "root"
		}
		fc.ID = strings.ToLower(base)
	}
	return nil
}

// Config controls the dirsync Manager.
type Config struct {
	DataDir          string
	DeviceID         string
	MasterKey        [32]byte
	ChunkSize        int64
	TargetPackSize   int64
	Compression      crypto.CompressionMode
	CacheMaxBytes    int64
	MaxDownloads     int
	ScanInterval     time.Duration
	SyncInterval     time.Duration
	Quiescence       time.Duration
	HookTimeout      time.Duration
	NowFn            func() time.Time
	DeviceActiveTTL  time.Duration
	PackGrace        time.Duration
	TombstoneGrace   time.Duration
	DedupLeaseTTL    time.Duration
	ProjOpts         hsync.ProjectionOptions
	ProjOptsExplicit bool

	// FullScanInterval is how often Run reads every synced folder completely, to catch what file
	// events missed (default 1h).
	FullScanInterval time.Duration
	// HeartbeatInterval is how often a device without changes shows that it is alive (default 1h).
	HeartbeatInterval time.Duration

	DisableLock bool // tests only when intentionally running single-process helpers

	watch func(root string, h watchHandler) (io.Closer, error) // replaced by tests

	placeBatchBytes int64 // likewise; see batchPuts
	maxSmallRanges  int64 // likewise
}

func DefaultConfig(dataDir string, masterKey [32]byte) Config {
	return Config{
		DataDir:        dataDir,
		MasterKey:      masterKey,
		ChunkSize:      4 * 1024 * 1024,
		TargetPackSize: 32 * 1024 * 1024,
		Compression:    crypto.CompressionFast,
		CacheMaxBytes:  256 * 1024 * 1024,
		MaxDownloads:   4,
		ScanInterval:   1 * time.Second,
		SyncInterval:   5 * time.Second,
		Quiescence:     500 * time.Millisecond,
	}
}

func (c *Config) fillDefaults() {
	if c.ChunkSize <= 0 {
		c.ChunkSize = 4 * 1024 * 1024
	}
	if c.TargetPackSize <= 0 {
		c.TargetPackSize = 32 * 1024 * 1024
	}
	if c.Compression == "" {
		c.Compression = crypto.CompressionFast
	}
	if c.CacheMaxBytes <= 0 {
		c.CacheMaxBytes = 256 * 1024 * 1024
	}
	if c.MaxDownloads <= 0 {
		c.MaxDownloads = 4
	}
	if c.ScanInterval <= 0 {
		c.ScanInterval = 1 * time.Second
	}
	if c.SyncInterval <= 0 {
		c.SyncInterval = 5 * time.Second
	}
	if c.FullScanInterval <= 0 {
		c.FullScanInterval = time.Hour
	}
	if c.NowFn == nil {
		c.NowFn = time.Now
	}
	if c.watch == nil {
		c.watch = watchDir
	}
	if c.maxSmallRanges <= 0 {
		c.maxSmallRanges = maxSmallRanges
	}
}

// BaselineEntry records the last synchronized state of one relative path inside a managed local directory.
type BaselineEntry struct {
	RelPath      string
	Kind         meta.InodeKind
	ObjID        string
	MergedObjs   string // comma-separated ObjIDs of a directory or file that is several objects in the vault
	HeadRev      string // of a directory, see dirRev
	IsConflict   bool
	ConflictKind string
	ConflictRev  string
	Size         int64
	MtimeNS      int64
	Mode         uint32
	DevID        uint64
	InoID        uint64
	ContentHash  string
	Target       string
	Extents      []hsync.ExtentRef
}

func (b *BaselineEntry) Clone() *BaselineEntry {
	if b == nil {
		return nil
	}
	cp := *b
	if len(b.Extents) > 0 {
		cp.Extents = make([]hsync.ExtentRef, len(b.Extents))
		copy(cp.Extents, b.Extents)
	}
	return &cp
}

// AllObjIDs returns ObjID, and the other objects that it is merged with.
func (b *BaselineEntry) AllObjIDs() []string {
	if b == nil {
		return nil
	}
	if b.MergedObjs != "" {
		parts := strings.Split(b.MergedObjs, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p != "" {
				out = append(out, p)
			}
		}
		if i := slices.Index(out, b.ObjID); i > 0 {
			out[0], out[i] = out[i], out[0]
		}
		if len(out) > 0 {
			return out
		}
	}
	if b.ObjID == "" {
		return nil
	}
	return []string{b.ObjID}
}

// is makes the entry version head of what the vault has at its path.
func (b *BaselineEntry) is(pe *hsync.ProjectedEntry) {
	b.ObjID, b.MergedObjs, b.HeadRev = pe.ObjID, strings.Join(pe.MergedObjIDs, ","), pe.HeadOpID.String()
}

// FolderReport summarizes one sync/backup pass for a single folder.
type FolderReport struct {
	FolderID        string       `json:"folder_id"`
	LocalDir        string       `json:"local_dir"`
	RemotePrefix    string       `json:"remote_prefix"`
	Mode            Mode         `json:"mode"`
	BackupPolicy    BackupPolicy `json:"backup_policy,omitempty"`
	Error           string       `json:"error,omitempty"` // why this folder is paused; the others are not affected
	LocalCreated    int          `json:"local_created"`
	LocalModified   int          `json:"local_modified"`
	LocalDeleted    int          `json:"local_deleted"`
	LocalMoved      int          `json:"local_moved"`
	LocalResolved   int          `json:"local_resolved"`
	RemoteApplied   int          `json:"remote_applied"`
	RemoteDeleted   int          `json:"remote_deleted"`
	RemoteMoved     int          `json:"remote_moved"`
	Conflicts       int          `json:"conflicts"`
	DeferredLocked  []string     `json:"deferred_locked,omitempty"`
	Missed          []MissedFile `json:"missed,omitempty"`
	SnapshotID      string       `json:"snapshot_id,omitempty"`
	SQLiteSnapshots int          `json:"sqlite_snapshots,omitempty"`
	SQLiteCopies    int          `json:"sqlite_copies,omitempty"` // of those, how many needed a temporary copy
	UploadedPacks   int          `json:"uploaded_packs"`
	UploadedBytes   int64        `json:"uploaded_bytes"`
	DedupSavedBytes int64        `json:"dedup_saved_bytes"`
	RepackedBytes   int64        `json:"repacked_bytes,omitempty"` // unchanged parts of files uploaded again, to speed up a restore
	DownloadedBytes int64        `json:"downloaded_bytes"`

	Skipped []SkippedPaths `json:"skipped,omitempty"` // left out on purpose

	resting  int                   // how many of DeferredLocked only have to rest, see isBeingWritten
	denied   int                   // how many of DeferredLocked wait for somebody to do something, see deny
	told     map[[2]string]bool    // paths and reasons in Missed
	restedAt time.Time             // when the first that rests has rested
	shards   map[string]time.Time  // of the snapshot, and when they were uploaded; zero if they were there
	snapshot *hsync.BackupSnapshot // published, but not checked
}

// SyncReport summarizes one Manager sync pass across folders.
type SyncReport struct {
	DeviceID   string         `json:"device_id"`
	PulledOps  int            `json:"pulled_ops"`
	PushedOps  int            `json:"pushed_ops"`
	Conflicts  int            `json:"conflicts"`
	ActiveDevs int            `json:"active_devices"`
	Folders    []FolderReport `json:"folders"`
}

// Err returns an error if any folder is paused or, for a backup, misses files.
func (r *SyncReport) Err() error {
	var errs []error
	for _, f := range r.Folders {
		if f.Error != "" {
			errs = append(errs, fmt.Errorf("folder %s is paused: %s", f.FolderID, f.Error))
		}
		if err := f.failedFiles(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// SyncOptions configures an explicit SyncOnce / Backup run.
type SyncOptions struct {
	FolderIDs     []string // if empty, all registered folders
	OnlyMode      Mode     // if non-empty, restrict to folders of this Mode
	ForceSnapshot bool     // create backup snapshot even if no files changed
	SnapshotNote  string
	UseQuiescence bool // true in background daemon mode, false in explicit one-shot CLI

	plan *passPlan // set by Run: what this pass has to look at
}

// GCOptions controls dirsync Gear-1 (dead-pack) and Gear-2 (zero-decrypt defragmentation) GC.
type GCOptions struct {
	DryRun           bool
	AllowRepack      bool           // Gear-2: zero-decrypt repack of sparse & tiny packs + atomic snapshot rewrite
	MinLiveRatio     float64        // repack sparse packs with 0 < liveRatio < MinLiveRatio (default 0.60)
	MinPackSize      int64          // merge healthy tiny packs smaller than this size when >= 2 exist (default 4 MiB)
	TargetPackSize   int64          // target repacked .hpk size (default cfg.TargetPackSize)
	MaxMoveBytes     int64          // repack only so much, the packs with the least use first (0 = everything)
	GracePeriod      *time.Duration // optional override for cfg.PackGrace (allows explicit 0s grace)
	SkipJournalPrune bool           // skip pruning pre-checkpoint CRDT journals
	Permanent        bool           // delete packs at once; otherwise they go to the trash
	ScanOrphans      bool           // also remove packs that nothing in the vault uses, whichever machine uploaded them
}

// foreignGrace is how long gc leaves alone what other machines have uploaded and may be about to use.
const foreignGrace = 24 * time.Hour

// GCReport summarizes multi-device safe GC & zero-decrypt defragmentation executed via dirsync.
type GCReport struct {
	DryRun             bool  `json:"dry_run"`
	PinnedByBackup     int   `json:"pinned_by_backup"`
	TombstonedPacks    int   `json:"tombstoned_packs"`
	HardDeleted        int   `json:"hard_deleted_packs"` // moved to the trash, unless GCOptions.Permanent
	SkippedUnsafe      int   `json:"skipped_unsafe"`
	OrphanPacks        int   `json:"orphan_packs"` // nothing uses them, and this machine did not upload them
	OrphanBytes        int64 `json:"orphan_bytes"`
	OrphansRemoved     int   `json:"orphans_removed"`           // with GCOptions.ScanOrphans
	OrphansRecent      int   `json:"orphans_recent,omitempty"`  // too new to count: an upload may be going on
	OrphansUnclear     int   `json:"orphans_unclear,omitempty"` // a drive may use them
	SparsePacks        int   `json:"sparse_packs,omitempty"`
	TinyPacks          int   `json:"tiny_packs,omitempty"`
	RepackedPacks      int   `json:"repacked_packs,omitempty"`
	LeftPacks          int   `json:"left_packs,omitempty"` // sparse and tiny ones beyond GCOptions.MaxMoveBytes
	NewPacks           int   `json:"new_packs,omitempty"`
	MovedBlobs         int   `json:"moved_blobs,omitempty"`
	RewrittenSnapshots int   `json:"rewritten_snapshots,omitempty"`
	PrunedTreeShards   int   `json:"pruned_tree_shards,omitempty"`
	PrunedJournals     int   `json:"pruned_journals,omitempty"`
	PrunedCheckpoints  int   `json:"pruned_checkpoints,omitempty"`
	PrunedHeartbeats   int   `json:"pruned_heartbeats,omitempty"`
	DownloadBytes      int64 `json:"download_bytes,omitempty"`
	UploadBytes        int64 `json:"upload_bytes,omitempty"`
	ReclaimedBytes     int64 `json:"reclaimed_bytes"`
}

// ConflictEntry describes one unresolved conflict in the vault.
type ConflictEntry struct {
	Path        string `json:"path"`
	PrimaryPath string `json:"primary_path"`
	Kind        string `json:"kind"`
	ObjID       string `json:"obj_id"`
	RevID       string `json:"rev_id,omitempty"`
	Size        int64  `json:"size"`
}

// NormalizeRemotePrefix validates and canonicalizes a vault subpath like "/notes" or "/".
func NormalizeRemotePrefix(p string) (string, error) {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	if p == "" || p == "/" {
		return "/", nil
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." || seg == "." {
			return "", fmt.Errorf("invalid remote_prefix %q: dot segments not allowed", p)
		}
		if strings.ContainsRune(seg, 0) {
			return "", fmt.Errorf("invalid remote_prefix %q: null byte", p)
		}
	}
	clean := path.Clean(p)
	if !strings.HasPrefix(clean, "/") {
		clean = "/" + clean
	}
	return clean, nil
}

// JoinVaultPath joins a canonical RemotePrefix and a canonical relative path.
func JoinVaultPath(prefix, rel string) string {
	rel = strings.Trim(rel, "/")
	if rel == "" {
		return prefix
	}
	if prefix == "/" {
		return "/" + rel
	}
	return prefix + "/" + rel
}

// StripVaultPrefix extracts the relative path under prefix (false if outside or equal to prefix itself).
func StripVaultPrefix(prefix, vaultPath string) (string, bool) {
	if prefix == "/" {
		if vaultPath == "/" || vaultPath == "" {
			return "", false
		}
		return strings.TrimPrefix(vaultPath, "/"), true
	}
	want := prefix + "/"
	if !strings.HasPrefix(vaultPath, want) {
		return "", false
	}
	rel := strings.TrimPrefix(vaultPath, want)
	if rel == "" {
		return "", false
	}
	return rel, true
}

// ValidateRelPath ensures a projected path cannot escape LocalDir or touch internal staging files.
func ValidateRelPath(rel string) error {
	if runtime.GOOS == "windows" && strings.Contains(rel, "\\") {
		return fmt.Errorf("unsafe relative path %q", rel)
	}
	return validVaultPath(rel)
}

// validVaultPath is ValidateRelPath for a path that another system may have made. A backslash is an
// ordinary character everywhere but on Windows.
func validVaultPath(rel string) error {
	if rel == "" {
		return errors.New("empty relative path")
	}
	if strings.HasPrefix(rel, "/") || strings.ContainsRune(rel, 0) {
		return fmt.Errorf("unsafe relative path %q", rel)
	}
	parts := strings.Split(rel, "/")
	for i, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("unsafe path segment in %q", rel)
		}
		if i == 0 && (seg == stagingDirName || seg == FolderMarkerName) {
			return fmt.Errorf("reserved internal path %q", rel)
		}
	}
	return nil
}

// PathsOverlap reports whether two canonical paths are equal or one is an ancestor of the other.
func PathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	if a == "/" || b == "/" {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func localDirsOverlap(a, b string) bool {
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if ca == cb {
		return true
	}
	sep := string(filepath.Separator)
	if !strings.HasSuffix(ca, sep) {
		ca += sep
	}
	if !strings.HasSuffix(cb, sep) {
		cb += sep
	}
	return strings.HasPrefix(ca, cb) || strings.HasPrefix(cb, ca)
}
