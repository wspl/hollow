package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

type fakeDriveItem struct {
	ID       string
	Name     string
	ParentID string
	MimeType string
	Data     []byte
	Trashed  bool
	ModTime  time.Time
}

type fakeResumableSession struct {
	ParentID string
	Name     string
	Total    int
	Buf      []byte
}

type fakeDriveServer struct {
	mu           sync.Mutex
	nextID       int
	items        map[string]*fakeDriveItem
	sessions     map[string]*fakeResumableSession
	injectStatus []int // pop one status code per request if non-empty
	shortReadN   atomic.Int32
	chunkPuts    atomic.Int32 // requests with a part of a resumable upload
	oauthRefresh atomic.Int64
	pageLimit    int          // of a listing; 2 if 0
	lists        atomic.Int64 // requests that list files
	blindGroups  atomic.Bool  // answer queries for several folders with nothing
	validToken   string
	srv          *httptest.Server
}

func newFakeDriveServer(t *testing.T) *fakeDriveServer {
	t.Helper()
	f := &fakeDriveServer{
		items:      make(map[string]*fakeDriveItem),
		sessions:   make(map[string]*fakeResumableSession),
		validToken: "tok_initial",
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

var (
	reName   = regexp.MustCompile(`name='([^']+)'`)
	reParent = regexp.MustCompile(`'([^']+)' in parents`)
)

func (f *fakeDriveServer) handle(w http.ResponseWriter, r *http.Request) {
	// OAuth token refresh endpoint
	if r.URL.Path == "/oauth/token" {
		n := f.oauthRefresh.Add(1)
		tok := fmt.Sprintf("tok_refreshed_%d", n)
		f.mu.Lock()
		f.validToken = tok
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": tok,
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
		return
	}

	// Verify Bearer auth token!
	f.mu.Lock()
	wantAuth := "Bearer " + f.validToken
	var inject int
	if len(f.injectStatus) > 0 {
		inject = f.injectStatus[0]
		f.injectStatus = f.injectStatus[1:]
	}
	f.mu.Unlock()

	if r.Header.Get("Authorization") != wantAuth {
		http.Error(w, "invalid oauth token", http.StatusUnauthorized)
		return
	}
	if inject != 0 {
		if inject == 403 {
			http.Error(w, `{"error":{"message":"userRateLimitExceeded"}}`, http.StatusForbidden)
			return
		}
		http.Error(w, fmt.Sprintf("injected HTTP %d", inject), inject)
		return
	}

	switch {
	case r.URL.Path == "/upload/files" && r.Method == http.MethodPost:
		ut := r.URL.Query().Get("uploadType")
		if ut == "multipart" {
			f.handleMultipart(w, r)
			return
		}
		if ut == "resumable" {
			f.handleResumableInit(w, r)
			return
		}
	case strings.HasPrefix(r.URL.Path, "/upload/session/") && r.Method == http.MethodPut:
		f.handleResumablePut(w, r)
		return
	case r.URL.Path == "/changes/startPageToken" && r.Method == http.MethodGet:
		f.mu.Lock()
		tok := fmt.Sprintf("%d", len(f.items)+1)
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"startPageToken": tok})
		return
	case r.URL.Path == "/changes" && r.Method == http.MethodGet:
		f.mu.Lock()
		var changes []map[string]any
		for _, it := range f.items {
			if !it.Trashed {
				changes = append(changes, map[string]any{
					"removed": false,
					"file": map[string]any{
						"id":           it.ID,
						"name":         it.Name,
						"parents":      []string{it.ParentID},
						"size":         fmt.Sprintf("%d", len(it.Data)),
						"modifiedTime": it.ModTime.Format(time.RFC3339),
						"trashed":      false,
					},
				})
			}
		}
		newTok := fmt.Sprintf("%d", len(f.items)+1)
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"newStartPageToken": newTok,
			"changes":           changes,
		})
		return
	case r.URL.Path == "/files" && r.Method == http.MethodGet:
		f.handleList(w, r)
		return
	case r.URL.Path == "/files" && r.Method == http.MethodPost:
		f.handleCreateFolder(w, r)
		return
	case strings.HasPrefix(r.URL.Path, "/files/"):
		id := strings.TrimPrefix(r.URL.Path, "/files/")
		switch r.Method {
		case http.MethodGet:
			f.handleDownload(w, r, id)
		case http.MethodPatch:
			f.handleTrash(w, r, id)
		case http.MethodDelete:
			f.handleDelete(w, r, id)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}
	http.Error(w, "not found: "+r.URL.Path, http.StatusNotFound)
}

func (f *fakeDriveServer) allocIDLocked(prefix string) string {
	f.nextID++
	return fmt.Sprintf("%s_%d", prefix, f.nextID)
}

func (f *fakeDriveServer) handleCreateFolder(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name     string   `json:"name"`
		MimeType string   `json:"mimeType"`
		Parents  []string `json:"parents"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	id := f.allocIDLocked("dir")
	pid := "root"
	if len(body.Parents) > 0 {
		pid = body.Parents[0]
	}
	f.items[id] = &fakeDriveItem{ID: id, Name: body.Name, ParentID: pid, MimeType: body.MimeType, ModTime: time.Now().UTC()}
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]string{"id": id})
}

func (f *fakeDriveServer) handleList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	var wantName string
	f.lists.Add(1)
	if m := reName.FindStringSubmatch(q); len(m) == 2 {
		wantName = m[1]
	}
	wantParent := make(map[string]bool)
	for _, m := range reParent.FindAllStringSubmatch(q, -1) {
		wantParent[m[1]] = true
	}
	blind := f.blindGroups.Load() && len(wantParent) > 1
	wantFolders := strings.Contains(q, driveFolderMime)

	f.mu.Lock()
	var matched []*fakeDriveItem
	for _, it := range f.items {
		if it.Trashed {
			continue
		}
		if blind || len(wantParent) > 0 && !wantParent[it.ParentID] {
			continue
		}
		if wantName != "" && it.Name != wantName {
			continue
		}
		if wantFolders && it.MimeType != driveFolderMime {
			continue
		}
		matched = append(matched, it)
	}
	f.mu.Unlock()
	sort.Slice(matched, func(i, j int) bool { return matched[i].ID < matched[j].ID })

	// Exercise real multi-page pagination (pageSize <= 2 when listing packs/shards!)
	start := 0
	if pt := r.URL.Query().Get("pageToken"); pt != "" {
		start, _ = strconv.Atoi(pt)
	}
	pageLim := max(f.pageLimit, 2)
	end := min(start+pageLim, len(matched))
	var nextPT string
	if end < len(matched) {
		nextPT = strconv.Itoa(end)
	}

	files := make([]map[string]any, 0, end-start)
	for _, it := range matched[start:end] {
		files = append(files, map[string]any{
			"id":           it.ID,
			"name":         it.Name,
			"size":         strconv.Itoa(len(it.Data)),
			"modifiedTime": it.ModTime.Format(time.RFC3339),
		})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"nextPageToken": nextPT,
		"files":         files,
	})
}

func (f *fakeDriveServer) handleMultipart(w http.ResponseWriter, r *http.Request) {
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	mr := multipart.NewReader(r.Body, params["boundary"])
	p1, err := mr.NextPart()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var meta struct {
		Name    string   `json:"name"`
		Parents []string `json:"parents"`
	}
	_ = json.NewDecoder(p1).Decode(&meta)
	p2, err := mr.NextPart()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	data, _ := io.ReadAll(p2)

	f.mu.Lock()
	id := f.allocIDLocked("file")
	pid := ""
	if len(meta.Parents) > 0 {
		pid = meta.Parents[0]
	}
	f.items[id] = &fakeDriveItem{ID: id, Name: meta.Name, ParentID: pid, Data: data, ModTime: time.Now().UTC()}
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "size": strconv.Itoa(len(data))})
}

func (f *fakeDriveServer) handleResumableInit(w http.ResponseWriter, r *http.Request) {
	var meta struct {
		Name    string   `json:"name"`
		Parents []string `json:"parents"`
	}
	_ = json.NewDecoder(r.Body).Decode(&meta)
	total, _ := strconv.Atoi(r.Header.Get("X-Upload-Content-Length"))
	f.mu.Lock()
	sid := f.allocIDLocked("sess")
	pid := ""
	if len(meta.Parents) > 0 {
		pid = meta.Parents[0]
	}
	f.sessions[sid] = &fakeResumableSession{ParentID: pid, Name: meta.Name, Total: total, Buf: make([]byte, total)}
	f.mu.Unlock()
	w.Header().Set("Location", f.srv.URL+"/upload/session/"+sid)
	w.WriteHeader(http.StatusOK)
}

func (f *fakeDriveServer) handleResumablePut(w http.ResponseWriter, r *http.Request) {
	sid := strings.TrimPrefix(r.URL.Path, "/upload/session/")
	cr := strings.TrimPrefix(r.Header.Get("Content-Range"), "bytes ")
	rangePart, _, _ := strings.Cut(cr, "/")
	sStr, eStr, _ := strings.Cut(rangePart, "-")
	start, _ := strconv.Atoi(sStr)
	end, _ := strconv.Atoi(eStr)
	chunk, _ := io.ReadAll(r.Body)
	f.chunkPuts.Add(1)

	f.mu.Lock()
	sess, ok := f.sessions[sid]
	if !ok {
		f.mu.Unlock()
		http.Error(w, "session not found", http.StatusNotFound)
		return
	}
	copy(sess.Buf[start:end+1], chunk)
	if end+1 < sess.Total {
		f.mu.Unlock()
		w.WriteHeader(http.StatusPermanentRedirect) // 308 Resume Incomplete
		return
	}
	id := f.allocIDLocked("resfile")
	f.items[id] = &fakeDriveItem{ID: id, Name: sess.Name, ParentID: sess.ParentID, Data: sess.Buf, ModTime: time.Now().UTC()}
	delete(f.sessions, sid)
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "size": strconv.Itoa(sess.Total)})
}

func (f *fakeDriveServer) handleDownload(w http.ResponseWriter, r *http.Request, id string) {
	f.mu.Lock()
	it, ok := f.items[id]
	f.mu.Unlock()
	if !ok || it.Trashed {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	out := it.Data
	if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
		sStr, eStr, _ := strings.Cut(strings.TrimPrefix(rng, "bytes="), "-")
		start, _ := strconv.Atoi(sStr)
		end, _ := strconv.Atoi(eStr)
		if end >= len(out) {
			end = len(out) - 1
		}
		out = out[start : end+1]
		w.WriteHeader(http.StatusPartialContent)
	}
	if f.shortReadN.Add(-1) >= 0 && len(out) > 4 {
		// Simulate truncated TCP stream (short read) to verify GetRange retry!
		_, _ = w.Write(out[:len(out)/2])
		return
	}
	_, _ = w.Write(out)
}

func (f *fakeDriveServer) handleTrash(w http.ResponseWriter, r *http.Request, id string) {
	f.mu.Lock()
	var change struct{ Trashed bool }
	err := json.NewDecoder(r.Body).Decode(&change)
	it, ok := f.items[id]
	if ok && err == nil {
		it.Trashed = change.Trashed
	}
	f.mu.Unlock()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (f *fakeDriveServer) handleDelete(w http.ResponseWriter, r *http.Request, id string) {
	f.mu.Lock()
	_, ok := f.items[id]
	delete(f.items, id)
	f.mu.Unlock()
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func newTestGDrive(t *testing.T, f *fakeDriveServer, expiredTok bool) *GDrive {
	t.Helper()
	tok := oauth2.Token{
		AccessToken:  "tok_initial",
		RefreshToken: "refresh_xyz",
		Expiry:       time.Now().Add(time.Hour),
	}
	if expiredTok {
		tok.AccessToken = "tok_expired"
		tok.Expiry = time.Now().Add(-time.Minute)
	}
	oauthCfg := &oauth2.Config{
		ClientID:     "cid",
		ClientSecret: "csec",
		Endpoint:     oauth2.Endpoint{TokenURL: f.srv.URL + "/oauth/token"},
	}
	tsCtx := context.WithValue(context.Background(), oauth2.HTTPClient, f.srv.Client())
	g := &GDrive{
		httpCli:        f.srv.Client(),
		ts:             oauthCfg.TokenSource(tsCtx, &tok),
		pace:           newPacer(1000),
		filesAPI:       f.srv.URL + "/files",
		uploadAPI:      f.srv.URL + "/upload/files",
		multipartLimit: 4096, // small threshold so tests cover BOTH multipart & multi-chunk resumable!
		resumableChunk: 2048,
		backoffBase:    2 * time.Millisecond,
		folders:        make(map[string]string),
	}
	ctx := context.Background()
	var err error
	g.rootID, err = g.ensurePath(ctx, "root", []string{"jfs-bench", "hollow-unit"})
	if err != nil {
		t.Fatalf("ensurePath: %v", err)
	}
	g.packsID, err = g.ensureFolder(ctx, g.rootID, "packs")
	if err != nil {
		t.Fatalf("ensure packs: %v", err)
	}
	g.metaID, err = g.ensureFolder(ctx, g.rootID, "meta")
	if err != nil {
		t.Fatalf("ensure meta: %v", err)
	}
	return g
}

func TestLoadRcloneGDriveConfig(t *testing.T) {
	p := filepath.Join(t.TempDir(), "rclone.conf")
	conf := `
# comment
[other]
type = s3

[gdrive]
type = drive
client_id = my-cid
client_secret = my-secret
token = {"access_token":"abc","refresh_token":"def","token_type":"Bearer"}
`
	if err := os.WriteFile(p, []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadRcloneGDriveConfig(p, "gdrive", "bench/v1")
	if err != nil {
		t.Fatalf("LoadRcloneGDriveConfig: %v", err)
	}
	if cfg.ClientID != "my-cid" || cfg.ClientSecret != "my-secret" || cfg.Token.RefreshToken != "def" || cfg.VaultFolder != "bench/v1" {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}
	if _, err := LoadRcloneGDriveConfig(p, "missing_section", ""); err == nil {
		t.Fatal("expected error for missing section")
	}
}

func TestGDrive_MultipartResumableRangeRetryOAuthAndListPagination(t *testing.T) {
	ctx := context.Background()
	fake := newFakeDriveServer(t)

	// Start with an EXPIRED token to verify automatic OAuth2 refresh!
	g := newTestGDrive(t, fake, true)
	if fake.oauthRefresh.Load() != 1 {
		t.Fatalf("expected 1 automatic OAuth refresh on expired token, got %d", fake.oauthRefresh.Load())
	}

	// 1. Multipart PutPack (<= 4096 B) + injected 429 & 503 & 403-userRateLimitExceeded retries!
	fake.mu.Lock()
	fake.injectStatus = []int{429, 503, 403}
	fake.mu.Unlock()
	smallData := bytes.Repeat([]byte("M"), 2000)
	id1, err := g.PutPack(ctx, "p_aaaa01", smallData)
	if err != nil {
		t.Fatalf("PutPack multipart with retries: %v", err)
	}
	if g.Stats().Retries.Load() < 3 {
		t.Errorf("expected >=3 retries recorded, got %d", g.Stats().Retries.Load())
	}

	// 2. Multi-chunk Resumable PutPack (> 4096 B with 2048 B chunks -> 3 chunks, two 308s + 200!)
	bigData := bytes.Repeat([]byte("R1234567"), 700) // 5600 bytes -> 3 chunks!
	id2, err := g.PutPack(ctx, "p_bbbb02", bigData)
	if err != nil {
		t.Fatalf("PutPack resumable 308: %v", err)
	}
	// A pack is usually a little larger than one chunk. That must not take a request of its own.
	fake.chunkPuts.Store(0)
	g.multipartLimit = 1024
	id5, err := g.PutPack(ctx, "p_bbbb05", bigData[:2048+500])
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Delete(ctx, id5); err != nil {
		t.Fatal(err)
	}
	g.multipartLimit = 4096
	if n := fake.chunkPuts.Load(); n != 1 {
		t.Errorf("%d requests for a pack just above the chunk size", n)
	}
	// Upload 2 more packs in different shards so ListPacks exercises multi-page pagination (pageSize=2)!
	id3, err := g.PutPack(ctx, "p_cccc03", []byte("pack3"))
	if err != nil {
		t.Fatal(err)
	}
	id4, err := g.PutPack(ctx, "p_dddd04", []byte("pack4"))
	if err != nil {
		t.Fatal(err)
	}

	// 3. GetRange full + partial + short-read recovery retry!
	fake.shortReadN.Store(1)
	gotPart, err := g.GetRange(ctx, id2, 100, 512)
	if err != nil || !bytes.Equal(gotPart, bigData[100:612]) {
		t.Fatalf("GetRange partial with short-read retry failed: err=%v len=%d", err, len(gotPart))
	}
	gotFull, err := g.GetRange(ctx, id1, 0, -1)
	if err != nil || !bytes.Equal(gotFull, smallData) {
		t.Fatalf("GetRange full failed: err=%v len=%d", err, len(gotFull))
	}

	// 4. Non-retryable 404 MUST fail fast without burning retries!
	r0 := g.Stats().Retries.Load()
	if _, err := g.GetRange(ctx, "nonexistent_id", 0, 16); err == nil {
		t.Fatal("expected 404 error on nonexistent_id")
	}
	if g.Stats().Retries.Load() != r0 {
		t.Errorf("404 should not retry, retries jumped %d -> %d", r0, g.Stats().Retries.Load())
	}

	// 5. Paginated ListPacks must return all 4 packs across 4 shards!
	packs, err := g.ListPacks(ctx)
	if err != nil || len(packs) != 4 {
		t.Fatalf("ListPacks expected 4 packs across paginated shards, got %d err=%v", len(packs), err)
	}

	// 6. PutSnapshot (small multipart + large streaming resumable via non-seekable reader with retry) + ListSnapshots
	snapData := []byte("encrypted-sqlite-snapshot")
	if _, err := g.PutSnapshot(ctx, "meta_2026.snap", bytes.NewReader(snapData), int64(len(snapData))); err != nil {
		t.Fatalf("PutSnapshot multipart: %v", err)
	}
	bigSnap := bytes.Repeat([]byte("HLWS2-STREAM-SNAP-"), 400) // 7200 B > 4096 multipartLimit -> 4 resumable chunks!
	fake.mu.Lock()
	fake.injectStatus = []int{503}
	fake.mu.Unlock()
	bigSnapID, err := g.PutSnapshot(ctx, "meta_2026_large.snap", io.NopCloser(bytes.NewReader(bigSnap)), int64(len(bigSnap)))
	if err != nil {
		t.Fatalf("PutSnapshot streaming resumable: %v", err)
	}
	gotBigSnap, err := g.GetRange(ctx, bigSnapID, 0, -1)
	if err != nil || !bytes.Equal(gotBigSnap, bigSnap) {
		t.Fatalf("GetRange streaming snapshot mismatch: got %d bytes err=%v", len(gotBigSnap), err)
	}
	snaps, err := g.ListSnapshots(ctx)
	if err != nil || len(snaps) != 2 {
		t.Fatalf("ListSnapshots unexpected: %+v err=%v", snaps, err)
	}

	// 7. Trash & Delete
	if err := g.Trash(ctx, id3); err != nil {
		t.Fatalf("Trash: %v", err)
	}
	if err := g.Delete(ctx, id4); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	packsAfter, err := g.ListPacks(ctx)
	if err != nil || len(packsAfter) != 2 {
		t.Fatalf("ListPacks after Trash+Delete expected 2, got %d err=%v", len(packsAfter), err)
	}

	// 8. SyncObjectStore + Drive changes.list PollSyncChanges!
	startTok, _, _, err := g.PollSyncChanges(ctx, "")
	if err != nil || startTok == "" {
		t.Fatalf("PollSyncChanges(init) failed: tok=%q err=%v", startTok, err)
	}
	syncPayload := []byte("encrypted-gdrive-journal-payload")
	syncID, err := g.PutObject(ctx, "journals/winlab-1/seq_000000000001.jnl.enc", syncPayload)
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	listed, err := g.ListObjects(ctx, "journals/")
	if err != nil || len(listed) != 1 || listed[0].Name != "journals/winlab-1/seq_000000000001.jnl.enc" {
		t.Fatalf("ListObjects(journals/) unexpected: %+v err=%v", listed, err)
	}
	gotSync, err := g.GetRange(ctx, syncID, 0, -1)
	if err != nil || !bytes.Equal(gotSync, syncPayload) {
		t.Fatalf("GetRange sync object mismatch: err=%v", err)
	}
	nextTok, changed, reset, err := g.PollSyncChanges(ctx, startTok)
	if err != nil || reset || nextTok == "" || len(changed) != 1 || changed[0].Name != "journals/winlab-1/seq_000000000001.jnl.enc" {
		t.Fatalf("PollSyncChanges unexpected: next=%q reset=%v changed=%+v err=%v", nextTok, reset, changed, err)
	}

	// 9. ListSnapshots multi-page pagination (fakeDriveServer pageLim == 2)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("snap_20261219T000000.000Z_d_%020d_%020d.delta.enc", i, i)
		if _, err := g.PutSnapshot(ctx, name, bytes.NewReader([]byte("delta")), 5); err != nil {
			t.Fatalf("PutSnapshot(%s): %v", name, err)
		}
	}
	allSnaps, err := g.ListSnapshots(ctx)
	if err != nil || len(allSnaps) < 5 {
		t.Fatalf("ListSnapshots paginated expected >=5 snapshots, got %d err=%v", len(allSnaps), err)
	}
}

func TestGDriveListsPacksOfManyFolders(t *testing.T) {
	ctx := context.Background()
	fake := newFakeDriveServer(t)
	fake.pageLimit = 1000
	g := newTestGDrive(t, fake, false)
	want := make(map[string]string)
	for i := range 300 {
		name := fmt.Sprintf("p_%04x", i*7)
		id, err := g.PutPack(ctx, name, []byte(name))
		if err != nil {
			t.Fatal(err)
		}
		want[name+".hpk"] = id
	}
	check := func(how string, list func(context.Context) ([]SnapshotInfo, error)) (requests int64) {
		t.Helper()
		before := fake.lists.Load()
		packs, err := list(ctx)
		if err != nil {
			t.Fatalf("%s: %v", how, err)
		}
		got := make(map[string]string)
		for _, p := range packs {
			got[p.Name] = p.RemoteID
			if p.Size != int64(len(p.Name)-len(".hpk")) || p.ModTime.IsZero() {
				t.Errorf("%s: %+v", how, p)
			}
		}
		if len(packs) != len(want) || !maps.Equal(got, want) {
			t.Errorf("%s: %d packs, %d different ones, not %d", how, len(packs), len(got), len(want))
		}
		return fake.lists.Load() - before
	}
	if n := check("in groups", g.ListPacks); n > 9 {
		t.Errorf("%d requests to list the packs", n)
	}
	check("one by one", g.ListPacksOneByOne)
	fake.blindGroups.Store(true)
	check("without an answer for groups", g.ListPacks)
	fake.blindGroups.Store(false)
	fake.pageLimit = 7
	check("in small pages", g.ListPacks)

	fake.mu.Lock()
	fake.injectStatus = []int{404}
	fake.mu.Unlock()
	if packs, err := g.ListPacks(ctx); err == nil {
		t.Errorf("%d packs in spite of an error", len(packs))
	}
}
// scopeCall is one Drive API request seen by scopeRecorder.
type scopeCall struct {
	Method string
	Path   string
	Query  url.Values
	Body   []byte
}

// scopeRecorder stands in for the Drive v3 API. It records every request and answers just
// enough (empty listings, fresh IDs, change tokens) for NewGDrive and the sync helpers to run.
type scopeRecorder struct {
	folderDriveID string // driveId returned for files.get on any folder (the root_folder_id lookup)
	srv           *httptest.Server
	mu            sync.Mutex
	calls         []scopeCall
}

func newScopeRecorder(t *testing.T, folderDriveID string) *scopeRecorder {
	t.Helper()
	rec := &scopeRecorder{folderDriveID: folderDriveID}
	rec.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rec.mu.Lock()
		rec.calls = append(rec.calls, scopeCall{Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(), Body: body})
		id := fmt.Sprintf("id_%d", len(rec.calls))
		rec.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/drive/v3/changes/startPageToken":
			_, _ = io.WriteString(w, `{"startPageToken":"1"}`)
		case r.URL.Path == "/drive/v3/changes":
			_, _ = io.WriteString(w, `{"newStartPageToken":"2","changes":[]}`)
		case r.Method == http.MethodPost:
			_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/drive/v3/files/"):
			_, _ = fmt.Fprintf(w, `{"id":%q,"driveId":%q}`, strings.TrimPrefix(r.URL.Path, "/drive/v3/files/"), rec.folderDriveID)
		default: // files.list
			_, _ = io.WriteString(w, `{"files":[]}`)
		}
	}))
	t.Cleanup(rec.srv.Close)
	return rec
}

func (rec *scopeRecorder) seen() []scopeCall {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]scopeCall(nil), rec.calls...)
}

// newScopeGDrive builds a GDrive against a fresh recorder through the HOLLOW_GDRIVE_ENDPOINT override.
func newScopeGDrive(t *testing.T, cfg GDriveConfig) (*GDrive, *scopeRecorder) {
	t.Helper()
	return newScopeGDriveIn(t, cfg, "")
}

// newScopeGDriveIn is newScopeGDrive for a folder that lives in the given Shared Drive ("" for My Drive).
func newScopeGDriveIn(t *testing.T, cfg GDriveConfig, folderDriveID string) (*GDrive, *scopeRecorder) {
	t.Helper()
	rec := newScopeRecorder(t, folderDriveID)
	t.Setenv("HOLLOW_GDRIVE_ENDPOINT", rec.srv.URL)
	g, err := NewGDrive(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewGDrive: %v", err)
	}
	return g, rec
}

// checkDriveScope asserts that a request carries exactly the scope parameters its endpoint documents.
// driveID is the expected Shared Drive ID, or "" for My Drive.
func checkDriveScope(t *testing.T, c scopeCall, driveID string) {
	t.Helper()
	want := func(key, val string) {
		t.Helper()
		if got := c.Query.Get(key); got != val {
			t.Errorf("%s %s: %s=%q, want %q", c.Method, c.Path, key, got, val)
		}
	}
	switch {
	case c.Path == "/drive/v3/changes/startPageToken":
		want("supportsAllDrives", "true")
		want("driveId", driveID)
	case c.Path == "/drive/v3/changes":
		want("supportsAllDrives", "true")
		want("includeItemsFromAllDrives", "true")
		want("corpora", "") // changes.list has no corpora parameter
		want("driveId", driveID)
	case c.Method == http.MethodGet && c.Path == "/drive/v3/files":
		want("supportsAllDrives", "true")
		want("includeItemsFromAllDrives", "true")
		if driveID != "" {
			want("corpora", "drive")
		} else {
			want("corpora", "")
		}
		want("driveId", driveID)
	default: // single-item create, upload
		want("supportsAllDrives", "true")
		want("driveId", "")
		want("corpora", "")
	}
}

func TestNewGDriveVaultAnchor(t *testing.T) {
	cases := []struct {
		name       string
		cfg        GDriveConfig
		wantParent string
		wantDrive  string
	}{
		{"my drive default", GDriveConfig{}, "root", ""},
		{"shared folder", GDriveConfig{RootFolderID: "shared_folder_1"}, "shared_folder_1", ""},
		{"shared drive", GDriveConfig{DriveID: "drive_1"}, "drive_1", "drive_1"},
		{"shared folder in shared drive", GDriveConfig{RootFolderID: "shared_folder_1", DriveID: "drive_1"}, "shared_folder_1", "drive_1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.VaultFolder = "hollow-vault"
			_, rec := newScopeGDrive(t, cfg)
			calls := rec.seen()

			// The vault folder lookup and creation must both be anchored at wantParent.
			wantQ := "name='hollow-vault' and '" + tc.wantParent + "' in parents"
			var sawLookup, sawCreate bool
			for _, c := range calls {
				if c.Method == http.MethodGet && c.Path == "/drive/v3/files" && strings.Contains(c.Query.Get("q"), wantQ) {
					sawLookup = true
				}
				if c.Method == http.MethodPost && c.Path == "/drive/v3/files" {
					var body struct {
						Name    string   `json:"name"`
						Parents []string `json:"parents"`
					}
					if err := json.Unmarshal(c.Body, &body); err == nil && body.Name == "hollow-vault" {
						sawCreate = true
						if len(body.Parents) != 1 || body.Parents[0] != tc.wantParent {
							t.Errorf("vault folder parents = %v, want [%s]", body.Parents, tc.wantParent)
						}
					}
				}
				if tc.wantParent != "root" && strings.Contains(c.Query.Get("q"), "'root' in parents") {
					t.Errorf("request searched My Drive root: %s", c.Query.Get("q"))
				}
				checkDriveScope(t, c, tc.wantDrive)
			}
			if !sawLookup {
				t.Errorf("no vault folder lookup under %q; calls: %+v", tc.wantParent, calls)
			}
			if !sawCreate {
				t.Errorf("no vault folder creation under %q", tc.wantParent)
			}
		})
	}
}

func TestGDriveSharedDriveSyncRequests(t *testing.T) {
	ctx := context.Background()
	g, rec := newScopeGDrive(t, GDriveConfig{DriveID: "drive_1", VaultFolder: "hollow-vault"})
	if _, err := g.ListSnapshots(ctx); err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	if _, _, _, err := g.PollSyncChanges(ctx, ""); err != nil {
		t.Fatalf("PollSyncChanges(start): %v", err)
	}
	if _, _, _, err := g.PollSyncChanges(ctx, "1"); err != nil {
		t.Fatalf("PollSyncChanges(changes): %v", err)
	}

	var sawList, sawStart, sawChanges bool
	for _, c := range rec.seen() {
		checkDriveScope(t, c, "drive_1")
		switch {
		case c.Method == http.MethodGet && c.Path == "/drive/v3/files" && strings.Contains(c.Query.Get("q"), " in parents and trashed=false"):
			sawList = true
		case c.Path == "/drive/v3/changes/startPageToken":
			sawStart = true
		case c.Path == "/drive/v3/changes" && c.Query.Get("pageToken") == "1":
			sawChanges = true
		}
	}
	if !sawList || !sawStart || !sawChanges {
		t.Fatalf("missing requests: list=%v startPageToken=%v changes=%v", sawList, sawStart, sawChanges)
	}
}

func TestLoadRcloneGDriveConfigSharedFolderKeys(t *testing.T) {
	t.Setenv("HOLLOW_GDRIVE_ENDPOINT", "")
	p := filepath.Join(t.TempDir(), "rclone.conf")
	conf := `
[gdrive]
type = drive
scope = drive
token = {"access_token":"abc","refresh_token":"def","token_type":"Bearer"}
root_folder_id = shared_folder_1
team_drive = drive_1
`
	if err := os.WriteFile(p, []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadRcloneGDriveConfig(p, "gdrive", "")
	if err != nil {
		t.Fatalf("LoadRcloneGDriveConfig: %v", err)
	}
	if cfg.RootFolderID != "shared_folder_1" || cfg.DriveID != "drive_1" {
		t.Fatalf("root_folder_id/team_drive not parsed: %+v", cfg)
	}

	// Remotes without the keys keep the My Drive defaults.
	plain := filepath.Join(t.TempDir(), "rclone.conf")
	if err := os.WriteFile(plain, []byte("[gdrive]\ntype = drive\ntoken = {\"access_token\":\"abc\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = LoadRcloneGDriveConfig(plain, "gdrive", "")
	if err != nil {
		t.Fatalf("LoadRcloneGDriveConfig(plain): %v", err)
	}
	if cfg.RootFolderID != "" || cfg.DriveID != "" {
		t.Fatalf("expected empty shared-drive keys, got %+v", cfg)
	}
}

// A root_folder_id inside a Shared Drive, with no drive_id configured, must be listed with the
// Shared Drive's driveId: files.list without it silently returns an incomplete tree.
func TestGDriveRootFolderDriveIDLookup(t *testing.T) {
	ctx := context.Background()
	g, rec := newScopeGDriveIn(t, GDriveConfig{RootFolderID: "shared_folder_1", VaultFolder: "hollow-vault"}, "drive_9")
	if g.driveID != "drive_9" {
		t.Fatalf("driveID = %q, want drive_9 from the folder lookup", g.driveID)
	}
	if _, err := g.ListSnapshots(ctx); err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	var sawLookup, sawList bool
	for _, c := range rec.seen() {
		checkDriveScope(t, c, "drive_9")
		if c.Method == http.MethodGet && c.Path == "/drive/v3/files/shared_folder_1" {
			sawLookup = true
			if got := c.Query.Get("fields"); got != "driveId" {
				t.Errorf("lookup fields = %q, want driveId", got)
			}
		}
		if c.Method == http.MethodGet && c.Path == "/drive/v3/files" && strings.Contains(c.Query.Get("q"), " in parents and trashed=false") {
			sawList = true
			if c.Query.Get("corpora") != "drive" || c.Query.Get("driveId") != "drive_9" {
				t.Errorf("list missing Shared Drive scope: corpora=%q driveId=%q", c.Query.Get("corpora"), c.Query.Get("driveId"))
			}
		}
	}
	if !sawLookup || !sawList {
		t.Fatalf("missing requests: lookup=%v list=%v", sawLookup, sawList)
	}
}

// A shared folder in My Drive has no driveId, so the lookup must leave the My Drive scope alone.
func TestGDriveSharedFolderInMyDriveHasNoDriveID(t *testing.T) {
	g, rec := newScopeGDriveIn(t, GDriveConfig{RootFolderID: "shared_folder_1", VaultFolder: "hollow-vault"}, "")
	if g.driveID != "" {
		t.Fatalf("driveID = %q, want empty for a My Drive folder", g.driveID)
	}
	for _, c := range rec.seen() {
		checkDriveScope(t, c, "")
	}
}

// An explicit drive_id is trusted as configured; the folder lookup is skipped.
func TestGDriveExplicitDriveIDSkipsLookup(t *testing.T) {
	g, rec := newScopeGDriveIn(t, GDriveConfig{RootFolderID: "shared_folder_1", DriveID: "drive_1", VaultFolder: "hollow-vault"}, "drive_9")
	if g.driveID != "drive_1" {
		t.Fatalf("driveID = %q, want configured drive_1", g.driveID)
	}
	for _, c := range rec.seen() {
		if c.Path == "/drive/v3/files/shared_folder_1" {
			t.Fatalf("unexpected folder lookup with drive_id set")
		}
	}
}

// files.delete returns 403 to Shared Drive Content managers; the item must be trashed instead.
func TestGDriveDeleteForbiddenFallsBackToTrash(t *testing.T) {
	ctx := context.Background()
	g, _ := newScopeGDrive(t, GDriveConfig{VaultFolder: "hollow-vault"})

	var mu sync.Mutex
	var methods []string
	var trashBody []byte
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		methods = append(methods, r.Method+" "+r.URL.Path)
		switch r.Method {
		case http.MethodDelete:
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":{"code":403,"errors":[{"reason":"insufficientFilePermissions"}]}}`)
		case http.MethodPatch:
			trashBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(stub.Close)
	g.filesAPI = stub.URL + "/drive/v3/files"

	if err := g.Delete(ctx, "file_1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(methods) != 2 || methods[0] != "DELETE /drive/v3/files/file_1" || methods[1] != "PATCH /drive/v3/files/file_1" {
		t.Fatalf("requests = %v, want DELETE then PATCH on the same file", methods)
	}
	if string(trashBody) != `{"trashed":true}` {
		t.Fatalf("trash body = %s", trashBody)
	}
}

// A 403 from Trash too (no permission at all) is an error, not a silent success.
func TestGDriveDeleteForbiddenAndTrashForbiddenErrors(t *testing.T) {
	ctx := context.Background()
	g, _ := newScopeGDrive(t, GDriveConfig{VaultFolder: "hollow-vault"})
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"code":403,"errors":[{"reason":"insufficientFilePermissions"}]}}`, http.StatusForbidden)
	}))
	t.Cleanup(stub.Close)
	g.filesAPI = stub.URL + "/drive/v3/files"
	if err := g.Delete(ctx, "file_1"); err == nil {
		t.Fatal("Delete succeeded although both delete and trash were forbidden")
	}
}

// A 404 on delete means the item is already gone, which is success.
func TestGDriveDeleteGoneIsSuccess(t *testing.T) {
	ctx := context.Background()
	g, _ := newScopeGDrive(t, GDriveConfig{VaultFolder: "hollow-vault"})
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	t.Cleanup(stub.Close)
	g.filesAPI = stub.URL + "/drive/v3/files"
	if err := g.Delete(ctx, "file_1"); err != nil {
		t.Fatalf("Delete of a missing item: %v", err)
	}
}
