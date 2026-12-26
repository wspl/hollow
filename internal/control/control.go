package control

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
)

type StatusResponse struct {
	MountPoint       string           `json:"mount_point"`
	CacheBytes       int64            `json:"cache_bytes"`
	Cache            cache.CacheStats `json:"cache"`
	ActiveUploads    int64            `json:"active_uploads"`
	Vault            meta.VaultStats `json:"vault"`
	LocalHits        int64           `json:"local_hits"`
	FrameFetches     int64           `json:"frame_fetches"`
	BlobFetches      int64           `json:"blob_fetches"`
	WholePackFetches int64           `json:"whole_pack_fetches"`
	AheadFetches     int64           `json:"ahead_fetches"`
	Link             vfs.Link        `json:"link"`
	BackendGets      int64           `json:"backend_gets"`
	BackendGetBytes  int64           `json:"backend_get_bytes"`
	BackendPuts      int64           `json:"backend_puts"`
	BackendPutBytes  int64           `json:"backend_put_bytes"`
	BackendRetries   int64           `json:"backend_retries"`
	SnapshotCount    int             `json:"snapshot_count"`
	GCDeadPacks      int             `json:"gc_dead_packs"`
	GCSparsePacks    int             `json:"gc_sparse_packs"`
	GCTinyPacks      int             `json:"gc_tiny_packs"`
	GCReclaimBytes   int64           `json:"gc_reclaimable_bytes"`
	ActiveJobs       int             `json:"active_jobs"`
	Compression      string          `json:"compression"`
}

type GCReq struct {
	DryRun           bool    `json:"dry_run"`
	MinLiveRatio     float64 `json:"min_live_ratio"`
	MinPackSize      int64   `json:"min_pack_size"`
	MaxMoveBytes     int64   `json:"max_move_bytes,omitempty"`
	Permanent        bool    `json:"permanent"`
	AllowRepack      bool    `json:"allow_repack"`
	ScanCloudOrphans bool    `json:"scan_cloud_orphans"`
}

type OffloadReq struct {
	Path             string `json:"path"`
	VaultPath        string `json:"vault_path,omitempty"`
	Policy           string `json:"policy,omitempty"` // upload | drop-caches | ignore-local
	EvictAfterUpload bool   `json:"evict_after_upload,omitempty"`
	DryRun           bool   `json:"dry_run,omitempty"`
}

type CancelJobReq struct {
	JobID   string `json:"job_id"`
	Restore bool   `json:"restore,omitempty"`
}

type RemoveReq struct {
	Path      string `json:"path"`
	Recursive bool   `json:"recursive"`
}

type PurgeReq struct {
	Path      string `json:"path"`
	Permanent bool   `json:"permanent"`
}

type PurgeResp struct {
	RemovedNodes int           `json:"removed_nodes"`
	GC           *vfs.GCReport `json:"gc"`
}

type SnapReq struct {
	Name string `json:"name"`
	Note string `json:"note,omitempty"`
}

type SyncNowReq struct {
	Flush bool `json:"flush"`
}

type SyncCheckpointResp struct {
	Path string `json:"path"`
}

type PathReq struct {
	Path      string `json:"path"`
	VaultPath string `json:"vault_path,omitempty"`
	Pinned    bool   `json:"pinned,omitempty"`
	Hydrate   bool   `json:"hydrate,omitempty"`
}

type FetchReq struct {
	Paths []string `json:"paths"` // in the vault, or below the mountpoint
}

type SnapshotResp struct {
	Kind     string `json:"kind,omitempty"`
	BaseID   string `json:"base_id,omitempty"`
	Name     string `json:"name"`
	RemoteID string `json:"remote_id"`
	RawBytes int64  `json:"raw_bytes"`
	EncBytes int64  `json:"enc_bytes"`
	FromSeq  int64  `json:"from_seq,omitempty"`
	ToSeq    int64  `json:"to_seq,omitempty"`
	OpCount  int    `json:"op_count,omitempty"`
}

type EvictResp struct {
	EvictedFiles int   `json:"evicted_files"`
	FreedBytes   int64 `json:"freed_bytes"`
}

type OffloadResp struct {
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

type Server struct {
	sockPath   string
	mountPoint string
	hfs        *vfs.FS
	srv        *http.Server
	ln         net.Listener
}

func StartServer(sockPath, mountPoint string, hfs *vfs.FS) (*Server, error) {
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		return nil, err
	}
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(sockPath, 0o600)

	s := &Server{sockPath: sockPath, mountPoint: mountPoint, hfs: hfs, ln: ln}
	mux := http.NewServeMux()
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/flush", s.handleFlush)
	mux.HandleFunc("/evict", s.handleEvict)
	mux.HandleFunc("/pin", s.handlePin)
	mux.HandleFunc("/fetch", s.handleFetch)
	mux.HandleFunc("/offload", s.handleOffload)
	mux.HandleFunc("/offloads", s.handleOffloads)
	mux.HandleFunc("/jobs", s.handleJobs)
	mux.HandleFunc("/jobs/cancel", s.handleJobCancel)
	mux.HandleFunc("/restore", s.handleRestore)
	mux.HandleFunc("/snapshot", s.handleSnapshot)
	mux.HandleFunc("/gc", s.handleGC)
	mux.HandleFunc("/rm", s.handleRemove)
	mux.HandleFunc("/purge", s.handlePurge)
	mux.HandleFunc("/snap/create", s.handleSnapCreate)
	mux.HandleFunc("/snap/list", s.handleSnapList)
	mux.HandleFunc("/snap/delete", s.handleSnapDelete)
	mux.HandleFunc("/sync/now", s.handleSyncNow)
	mux.HandleFunc("/sync/status", s.handleSyncStatus)
	mux.HandleFunc("/sync/checkpoint", s.handleSyncCheckpoint)
	mux.HandleFunc("/sync/conflicts", s.handleSyncConflicts)
	mux.HandleFunc("/sync/resolve", s.handleSyncResolve)

	s.srv = &http.Server{Handler: mux}
	go func() { _ = s.srv.Serve(ln) }()
	return s, nil
}

func (s *Server) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.srv.Shutdown(ctx)
	_ = os.Remove(s.sockPath)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	vs, err := s.hfs.Meta().Stats()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	bs := s.hfs.Backend().Stats()
	snaps, _ := s.hfs.Meta().ListSnapshots()
	gcDry, _ := s.hfs.RunGC(r.Context(), vfs.GCOptions{
		DryRun:         true,
		SkipBackupScan: true,
		AllowRepack:    true,
		MinLiveRatio:   0.60,
		MinPackSize:    4 << 20,
	})
	resp := StatusResponse{
		MountPoint:       s.mountPoint,
		CacheBytes:       s.hfs.Cache().CacheBytes(),
		Cache:            s.hfs.Cache().Stats(),
		ActiveUploads:    s.hfs.Packer().ActiveUploads(),
		Vault:            *vs,
		LocalHits:        s.hfs.Metrics.LocalHits.Load(),
		FrameFetches:     s.hfs.Metrics.FrameFetches.Load(),
		BlobFetches:      s.hfs.Metrics.BlobFetches.Load(),
		WholePackFetches: s.hfs.Metrics.WholePackFetches.Load(),
		AheadFetches:     s.hfs.Metrics.AheadFetches.Load(),
		Link:             s.hfs.LinkInfo(),
		BackendGets:      bs.GetRequests.Load(),
		BackendGetBytes:  bs.GetBytes.Load(),
		BackendPuts:      bs.PutRequests.Load(),
		BackendPutBytes:  bs.PutBytes.Load(),
		BackendRetries:   bs.Retries.Load(),
		SnapshotCount:    len(snaps),
		ActiveJobs:       s.hfs.ActiveJobCount(),
		Compression:      string(s.hfs.Packer().Config().Compression),
	}
	if gcDry != nil {
		resp.GCDeadPacks = gcDry.DeadPacks
		resp.GCSparsePacks = gcDry.SparsePacks
		resp.GCTinyPacks = gcDry.TinyPacks
		resp.GCReclaimBytes = gcDry.ReclaimableBytes
	}
	writeJSON(w, resp)
}

func (s *Server) handleFlush(w http.ResponseWriter, r *http.Request) {
	if err := s.hfs.FlushAll(r.Context()); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *Server) handleEvict(w http.ResponseWriter, r *http.Request) {
	var req PathReq
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Path == "" {
		req.Path = "/"
	}
	cnt, freed, err := s.hfs.Evict(req.Path)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, EvictResp{EvictedFiles: cnt, FreedBytes: freed})
}

func (s *Server) handlePin(w http.ResponseWriter, r *http.Request) {
	var req PathReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	cnt, err := s.hfs.Pin(r.Context(), req.Path, req.Pinned, req.Hydrate)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, map[string]int{"updated": cnt})
}

func (s *Server) handleFetch(w http.ResponseWriter, r *http.Request) {
	var req FetchReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	for i, p := range req.Paths {
		if rel, err := filepath.Rel(s.mountPoint, p); err == nil && filepath.IsAbs(p) && filepath.IsLocal(rel) {
			req.Paths[i] = filepath.ToSlash(rel)
		}
	}
	res, err := s.hfs.Fetch(r.Context(), req.Paths)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("full") == "1" {
		name, rid, rawB, encB, err := s.hfs.SnapshotMeta(r.Context())
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		writeJSON(w, SnapshotResp{Kind: "base", Name: name, RemoteID: rid, RawBytes: rawB, EncBytes: encB})
		return
	}
	res, err := s.hfs.SnapshotMetaIncremental(r.Context())
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, SnapshotResp{
		Kind:     res.Kind,
		BaseID:   res.BaseID,
		Name:     res.Name,
		RemoteID: res.RemoteID,
		RawBytes: res.RawBytes,
		EncBytes: res.EncBytes,
		FromSeq:  res.FromSeq,
		ToSeq:    res.ToSeq,
		OpCount:  res.OpCount,
	})
}

func (s *Server) handleOffload(w http.ResponseWriter, r *http.Request) {
	var req OffloadReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	res, err := s.hfs.OffloadLocalDirWithOptions(vfs.OffloadOptions{
		SrcDir:           req.Path,
		MountPoint:       s.mountPoint,
		VaultRelPath:     req.VaultPath,
		Policy:           req.Policy,
		EvictAfterUpload: req.EvictAfterUpload,
		DryRun:           req.DryRun,
	})
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleOffloads(w http.ResponseWriter, r *http.Request) {
	list, err := s.hfs.ListOffloadSummaries()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, list)
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.hfs.ListJobs())
}

func (s *Server) handleJobCancel(w http.ResponseWriter, r *http.Request) {
	var req CancelJobReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.JobID == "" {
		http.Error(w, "job_id required", 400)
		return
	}
	st, err := s.hfs.CancelJob(r.Context(), req.JobID, req.Restore)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, st)
}

func (s *Server) handleRestore(w http.ResponseWriter, r *http.Request) {
	var req PathReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	cnt, sz, err := s.hfs.RestoreLocalDir(r.Context(), req.Path)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, OffloadResp{Files: cnt, Bytes: sz})
}

func (s *Server) handleGC(w http.ResponseWriter, r *http.Request) {
	var req GCReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	rep, err := s.hfs.RunGC(r.Context(), vfs.GCOptions{
		DryRun:           req.DryRun,
		MinLiveRatio:     req.MinLiveRatio,
		MinPackSize:      req.MinPackSize,
		MaxMoveBytes:     req.MaxMoveBytes,
		Permanent:        req.Permanent,
		AllowRepack:      req.AllowRepack,
		ScanCloudOrphans: req.ScanCloudOrphans,
	})
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, rep)
}

func (s *Server) handleRemove(w http.ResponseWriter, r *http.Request) {
	var req RemoveReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	res, err := s.hfs.RemovePath(req.Path, req.Recursive)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handlePurge(w http.ResponseWriter, r *http.Request) {
	var req PurgeReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	removed, rep, err := s.hfs.PurgePath(r.Context(), req.Path, req.Permanent)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, PurgeResp{RemovedNodes: removed, GC: rep})
}

func (s *Server) handleSnapCreate(w http.ResponseWriter, r *http.Request) {
	var req SnapReq
	_ = json.NewDecoder(r.Body).Decode(&req)
	rec, err := s.hfs.Meta().CreateSnapshot(req.Name, req.Note)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, rec)
}

func (s *Server) handleSnapList(w http.ResponseWriter, r *http.Request) {
	list, err := s.hfs.Meta().ListSnapshots()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, list)
}

func (s *Server) handleSnapDelete(w http.ResponseWriter, r *http.Request) {
	var req SnapReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Name == "" {
		http.Error(w, "snapshot name required", 400)
		return
	}
	if err := s.hfs.Meta().DeleteSnapshot(req.Name); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, map[string]string{"deleted": req.Name})
}

func (s *Server) handleSyncNow(w http.ResponseWriter, r *http.Request) {
	var req SyncNowReq
	_ = json.NewDecoder(r.Body).Decode(&req)
	rep, err := s.hfs.SyncNow(r.Context(), req.Flush)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, rep)
}

func (s *Server) handleSyncStatus(w http.ResponseWriter, r *http.Request) {
	st := s.hfs.SyncStatus()
	if st == nil {
		http.Error(w, "multi-device sync is not enabled on this mount", 400)
		return
	}
	writeJSON(w, st)
}

func (s *Server) handleSyncCheckpoint(w http.ResponseWriter, r *http.Request) {
	p, err := s.hfs.WriteSyncCheckpoint(r.Context())
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, SyncCheckpointResp{Path: p})
}

func (s *Server) handleSyncConflicts(w http.ResponseWriter, r *http.Request) {
	list := s.hfs.SyncConflicts()
	if list == nil {
		list = []vfs.ConflictInfo{}
	}
	writeJSON(w, list)
}

func (s *Server) handleSyncResolve(w http.ResponseWriter, r *http.Request) {
	var req PathReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := s.hfs.ResolveConflict(req.Path); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

// Client talks to a running hollow mount daemon over its Unix domain socket.
type Client struct {
	hc *http.Client
}

func NewClient(sockPath string) *Client {
	return &Client{
		hc: &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
				},
			},
		},
	}
}

func (c *Client) call(method, endpoint string, reqBody, respOut any) error {
	var body io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, "http://hollow"+endpoint, body)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("daemon error (%d): %s", resp.StatusCode, string(bytes.TrimSpace(msg)))
	}
	if respOut != nil {
		return json.NewDecoder(resp.Body).Decode(respOut)
	}
	return nil
}

func (c *Client) Status() (*StatusResponse, error) {
	var out StatusResponse
	return &out, c.call(http.MethodGet, "/status", nil, &out)
}
func (c *Client) Flush() error { return c.call(http.MethodPost, "/flush", nil, nil) }
func (c *Client) Evict(p string) (*EvictResp, error) {
	var out EvictResp
	return &out, c.call(http.MethodPost, "/evict", PathReq{Path: p}, &out)
}
func (c *Client) Pin(p string, pinned bool, hydrate bool) (int, error) {
	var out map[string]int
	err := c.call(http.MethodPost, "/pin", PathReq{Path: p, Pinned: pinned, Hydrate: hydrate}, &out)
	return out["updated"], err
}
func (c *Client) Fetch(paths []string) (*vfs.FetchResult, error) {
	var out vfs.FetchResult
	return &out, c.call(http.MethodPost, "/fetch", FetchReq{Paths: paths}, &out)
}
func (c *Client) Snapshot() (*SnapshotResp, error) {
	return c.SnapshotFull(false)
}
func (c *Client) SnapshotFull(full bool) (*SnapshotResp, error) {
	var out SnapshotResp
	path := "/snapshot"
	if full {
		path = "/snapshot?full=1"
	}
	return &out, c.call(http.MethodPost, path, nil, &out)
}
func (c *Client) Offload(req OffloadReq) (*vfs.OffloadResult, error) {
	var out vfs.OffloadResult
	return &out, c.call(http.MethodPost, "/offload", req, &out)
}
func (c *Client) Offloads() ([]meta.OffloadSummary, error) {
	var out []meta.OffloadSummary
	return out, c.call(http.MethodGet, "/offloads", nil, &out)
}
func (c *Client) Jobs() ([]vfs.JobStatus, error) {
	var out []vfs.JobStatus
	return out, c.call(http.MethodGet, "/jobs", nil, &out)
}
func (c *Client) CancelJob(jobID string, restore bool) (*vfs.JobStatus, error) {
	var out vfs.JobStatus
	return &out, c.call(http.MethodPost, "/jobs/cancel", CancelJobReq{JobID: jobID, Restore: restore}, &out)
}
func (c *Client) Restore(origPath string) (*OffloadResp, error) {
	var out OffloadResp
	return &out, c.call(http.MethodPost, "/restore", PathReq{Path: origPath}, &out)
}
func (c *Client) GC(req GCReq) (*vfs.GCReport, error) {
	var out vfs.GCReport
	return &out, c.call(http.MethodPost, "/gc", req, &out)
}
func (c *Client) Remove(p string, recursive bool) (*vfs.RemoveResult, error) {
	var out vfs.RemoveResult
	return &out, c.call(http.MethodPost, "/rm", RemoveReq{Path: p, Recursive: recursive}, &out)
}
func (c *Client) Purge(p string, permanent bool) (*PurgeResp, error) {
	var out PurgeResp
	return &out, c.call(http.MethodPost, "/purge", PurgeReq{Path: p, Permanent: permanent}, &out)
}
func (c *Client) SnapCreate(name, note string) (*meta.SnapshotRecord, error) {
	var out meta.SnapshotRecord
	return &out, c.call(http.MethodPost, "/snap/create", SnapReq{Name: name, Note: note}, &out)
}
func (c *Client) SnapList() ([]meta.SnapshotRecord, error) {
	var out []meta.SnapshotRecord
	return out, c.call(http.MethodGet, "/snap/list", nil, &out)
}
func (c *Client) SnapDelete(name string) error {
	return c.call(http.MethodPost, "/snap/delete", SnapReq{Name: name}, nil)
}
func (c *Client) SyncNow(flush bool) (*vfs.SyncReport, error) {
	var out vfs.SyncReport
	return &out, c.call(http.MethodPost, "/sync/now", SyncNowReq{Flush: flush}, &out)
}
func (c *Client) SyncStatus() (*hsync.EngineStats, error) {
	var out hsync.EngineStats
	return &out, c.call(http.MethodGet, "/sync/status", nil, &out)
}
func (c *Client) SyncCheckpoint() (*SyncCheckpointResp, error) {
	var out SyncCheckpointResp
	return &out, c.call(http.MethodPost, "/sync/checkpoint", nil, &out)
}
func (c *Client) SyncConflicts() ([]vfs.ConflictInfo, error) {
	var out []vfs.ConflictInfo
	return out, c.call(http.MethodGet, "/sync/conflicts", nil, &out)
}
func (c *Client) SyncResolve(conflictPath string) error {
	return c.call(http.MethodPost, "/sync/resolve", PathReq{Path: conflictPath}, nil)
}
