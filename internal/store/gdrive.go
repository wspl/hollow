package store

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/time/rate"
)

const (
	driveFilesAPI       = "https://www.googleapis.com/drive/v3/files"
	driveUploadAPI      = "https://www.googleapis.com/upload/drive/v3/files"
	driveFolderMime     = "application/vnd.google-apps.folder"
	resumableChunkBytes = 32 * 1024 * 1024 // 32 MiB chunks: uploads a full 32 MiB pack in 1 single PUT RTT
)

type GDriveConfig struct {
	ClientID     string       `json:"client_id"`
	ClientSecret string       `json:"client_secret"`
	Token        oauth2.Token `json:"token"`
	VaultFolder  string       `json:"vault_folder"`   // e.g. "hollow-vault"
	RootFolderID string       `json:"root_folder_id"` // optional; Drive folder to create vault_folder under (shared folders)
	DriveID      string       `json:"drive_id"`       // optional; Shared Drive ID (rclone team_drive)
	ProxyURL     string       `json:"proxy_url"`      // optional; falls back to env HTTPS_PROXY
	RPSLimit     float64      `json:"rps_limit"`      // default 24 req/s
}

// LoadRcloneGDriveConfig parses client_id, client_secret, and token from an rclone.conf section.
// If HOLLOW_GDRIVE_ENDPOINT is set (e.g., for local harsh-cloud benchmarking), a synthetic
// static token is returned without requiring an rclone.conf file.
func LoadRcloneGDriveConfig(confPath, section, vaultFolder string) (*GDriveConfig, error) {
	if strings.TrimSpace(os.Getenv("HOLLOW_GDRIVE_ENDPOINT")) != "" {
		if vaultFolder == "" {
			vaultFolder = "hollow-vault"
		}
		return &GDriveConfig{
			VaultFolder: vaultFolder,
			RPSLimit:    24,
			Token: oauth2.Token{
				AccessToken: "local-bench-token",
				TokenType:   "Bearer",
				Expiry:      time.Now().Add(24 * time.Hour),
			},
		}, nil
	}
	f, err := os.Open(confPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	cfg := &GDriveConfig{VaultFolder: vaultFolder, RPSLimit: 24}
	inSec := false
	header := "[" + section + "]"
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			inSec = (line == header)
			continue
		}
		if !inSec {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		switch k {
		case "client_id":
			cfg.ClientID = v
		case "client_secret":
			cfg.ClientSecret = v
		case "root_folder_id":
			cfg.RootFolderID = v
		case "team_drive":
			cfg.DriveID = v
		case "token":
			if err := json.Unmarshal([]byte(v), &cfg.Token); err != nil {
				return nil, fmt.Errorf("parse rclone token json: %w", err)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if cfg.Token.RefreshToken == "" && cfg.Token.AccessToken == "" {
		return nil, fmt.Errorf("section %q in %s missing OAuth token", section, confPath)
	}
	if cfg.VaultFolder == "" {
		cfg.VaultFolder = "hollow-vault"
	}
	return cfg, nil
}

type GDrive struct {
	cfg            GDriveConfig
	httpCli        *http.Client
	ts             oauth2.TokenSource
	limiter        *rate.Limiter
	stats          Stats
	filesAPI       string
	uploadAPI      string
	multipartLimit int
	resumableChunk int
	backoffBase    time.Duration

	folderMu          sync.Mutex
	folders           map[string]string      // "parentID/name" -> folderID
	folderInflight    map[string]*folderCall // per-key singleflight to avoid duplicate folder creation
	packsShardsLoaded bool                   // true once existing packs/<shard> subfolders are pre-cached
	rootID            string                 // vault root folder ID
	driveID           string                 // Shared Drive ID; "" for My Drive / shared folders
	packsID           string                 // vault/packs folder ID
	metaID            string                 // vault/meta folder ID
	syncID            string                 // vault/sync folder ID (lazily ensured)

	syncListMu       sync.Mutex
	syncListCache    []SnapshotInfo
	syncListCachedAt time.Time
	syncListInflight *syncListCall
}

type syncListCall struct {
	done chan struct{}
	res  []SnapshotInfo
	err  error
}

type folderCall struct {
	done chan struct{}
	id   string
	err  error
}

// vaultAnchor returns the Drive folder that vault_folder is created under. A shared folder
// is used when root_folder_id is set; otherwise a Shared Drive's root (whose ID equals the
// drive ID); otherwise the My Drive root.
func vaultAnchor(cfg GDriveConfig) string {
	switch {
	case cfg.RootFolderID != "":
		return cfg.RootFolderID
	case cfg.DriveID != "":
		return cfg.DriveID
	default:
		return "root"
	}
}

// itemScope lets single-item requests (create, upload, get, trash, delete) address items in
// Shared Drives and in folders shared with the account.
const itemScope = "supportsAllDrives=true"

// driveIDParam returns the driveId query fragment for endpoints that accept it, or "" for My Drive.
func (g *GDrive) driveIDParam() string {
	if g.driveID == "" {
		return ""
	}
	return "&driveId=" + url.QueryEscape(g.driveID)
}

// listScope is appended to files.list calls. corpora=drive with driveId is required to search
// inside one Shared Drive; otherwise the default corpus (the user's Drive) is searched.
func (g *GDrive) listScope() string {
	s := "&" + itemScope + "&includeItemsFromAllDrives=true"
	if g.driveID != "" {
		s += "&corpora=drive" + g.driveIDParam()
	}
	return s
}

func NewGDrive(ctx context.Context, cfg GDriveConfig) (*GDrive, error) {
	if cfg.RPSLimit <= 0 {
		cfg.RPSLimit = 24
	}
	if cfg.VaultFolder == "" {
		cfg.VaultFolder = "hollow-vault"
	}
	proxyFn := http.ProxyFromEnvironment
	if cfg.ProxyURL != "" {
		pu, err := url.Parse(cfg.ProxyURL)
		if err != nil {
			return nil, fmt.Errorf("invalid proxy url: %w", err)
		}
		proxyFn = http.ProxyURL(pu)
	}
	// Use HTTP/1.1 keep-alive connection pool rather than HTTP/2 multiplexing:
	// over high-RTT (~220ms) proxies, Go's single-connection HTTP/2 flow-control window
	// severely throttles concurrent uploads/downloads compared to per-stream TCP windows.
	customEP := strings.TrimRight(strings.TrimSpace(os.Getenv("HOLLOW_GDRIVE_ENDPOINT")), "/")
	if customEP != "" {
		proxyFn = nil
	}
	tr := &http.Transport{
		Proxy:                 proxyFn,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          make(map[string]func(authority string, c *tls.Conn) http.RoundTripper),
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   64,
		MaxConnsPerHost:       64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   20 * time.Second,
		ResponseHeaderTimeout: 90 * time.Second,
	}
	baseCli := &http.Client{Transport: tr}
	oauthCfg := &oauth2.Config{
		ClientID:     cfg.ClientID,
		ClientSecret: cfg.ClientSecret,
		Endpoint: oauth2.Endpoint{
			AuthURL:  "https://accounts.google.com/o/oauth2/auth",
			TokenURL: "https://oauth2.googleapis.com/token",
		},
	}
	tsCtx := context.WithValue(context.Background(), oauth2.HTTPClient, baseCli)
	ts := oauthCfg.TokenSource(tsCtx, &cfg.Token)

	fAPI, uAPI := driveFilesAPI, driveUploadAPI
	if customEP != "" {
		fAPI = customEP + "/drive/v3/files"
		uAPI = customEP + "/upload/drive/v3/files"
		ts = oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "local-bench-token", TokenType: "Bearer"})
	}
	g := &GDrive{
		cfg:            cfg,
		httpCli:        baseCli,
		ts:             ts,
		limiter:        rate.NewLimiter(rate.Limit(cfg.RPSLimit), 32),
		filesAPI:       fAPI,
		uploadAPI:      uAPI,
		multipartLimit: 5 * 1024 * 1024,
		resumableChunk: resumableChunkBytes,
		backoffBase:    300 * time.Millisecond,
		folders:        make(map[string]string),
		folderInflight: make(map[string]*folderCall),
		driveID:        cfg.DriveID,
	}
	// A shared folder inside a Shared Drive needs driveId for files.list to see its contents.
	// Without drive_id configured, look it up once here rather than list an incomplete tree.
	if cfg.RootFolderID != "" && cfg.DriveID == "" {
		driveID, err := g.lookupFolderDriveID(ctx, cfg.RootFolderID)
		if err != nil {
			return nil, fmt.Errorf("look up root_folder_id %q: %w", cfg.RootFolderID, err)
		}
		g.driveID = driveID
	}
	// Ensure vault root, packs/, meta/ folders exist under the configured anchor.
	rootID, err := g.ensurePath(ctx, vaultAnchor(cfg), strings.Split(strings.Trim(cfg.VaultFolder, "/"), "/"))
	if err != nil {
		return nil, fmt.Errorf("ensure vault folder %q: %w", cfg.VaultFolder, err)
	}
	// Ensure packs/ and meta/ siblings concurrently (saves 1-2 RTTs on startup).
	var (
		packsID, metaID   string
		packsErr, metaErr error
		initWG            sync.WaitGroup
	)
	initWG.Add(2)
	go func() {
		defer initWG.Done()
		packsID, packsErr = g.ensureFolder(ctx, rootID, "packs")
	}()
	go func() {
		defer initWG.Done()
		metaID, metaErr = g.ensureFolder(ctx, rootID, "meta")
	}()
	initWG.Wait()
	if packsErr != nil {
		return nil, packsErr
	}
	if metaErr != nil {
		return nil, metaErr
	}
	g.rootID = rootID
	g.packsID = packsID
	g.metaID = metaID
	// Pre-cache existing packs/<00..ff> shard folder IDs in 1 single LIST so PutPack never wastes
	// an extra 800 ms lookup RTT per shard (and brand-new shards skip the lookup straight to CREATE).
	_ = g.preloadPacksShards(ctx)
	return g, nil
}

func (g *GDrive) Stats() *Stats { return &g.stats }

// driveError is an answer of Drive that is not a success.
type driveError struct {
	status int
	body   string
}

func (e *driveError) Error() string { return fmt.Sprintf("gdrive HTTP %d: %s", e.status, e.body) }

func isGone(err error) bool {
	var de *driveError
	return errors.As(err, &de) && de.status == http.StatusNotFound
}

func (g *GDrive) doWithRetry(ctx context.Context, buildReq func() (*http.Request, error)) (*http.Response, error) {
	const maxAttempts = 6
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := g.limiter.Wait(ctx); err != nil {
			return nil, err
		}
		tok, err := g.ts.Token()
		if err != nil {
			return nil, fmt.Errorf("oauth token: %w", err)
		}
		req, err := buildReq()
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok.AccessToken)

		resp, err := g.httpCli.Do(req)
		if err == nil {
			if resp.StatusCode >= 200 && resp.StatusCode < 300 || resp.StatusCode == 308 {
				return resp, nil
			}
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			retryable := resp.StatusCode == 429 || resp.StatusCode >= 500 ||
				(resp.StatusCode == 403 && (strings.Contains(string(body), "RateLimit") || strings.Contains(string(body), "rateLimit") || strings.Contains(string(body), "userRateLimitExceeded")))
			lastErr = &driveError{resp.StatusCode, strings.TrimSpace(string(body))}
			if !retryable {
				return nil, lastErr
			}
		} else {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
		}
		g.stats.Retries.Add(1)
		base := g.backoffBase
		if base <= 0 {
			base = 300 * time.Millisecond
		}
		jitter := time.Duration(rand.IntN(max(1, int(base/time.Millisecond)))) * time.Millisecond
		backoff := (base << attempt) + jitter
		if backoff > 10*time.Second {
			backoff = 10 * time.Second
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
	return nil, fmt.Errorf("gdrive retries exhausted: %w", lastErr)
}

func (g *GDrive) ensurePath(ctx context.Context, parentID string, parts []string) (string, error) {
	cur := parentID
	for _, p := range parts {
		if p == "" {
			continue
		}
		var err error
		cur, err = g.ensureFolder(ctx, cur, p)
		if err != nil {
			return "", err
		}
	}
	return cur, nil
}

func (g *GDrive) ensureFolder(ctx context.Context, parentID, name string) (string, error) {
	key := parentID + "/" + name
	g.folderMu.Lock()
	if id, ok := g.folders[key]; ok {
		g.folderMu.Unlock()
		return id, nil
	}
	if call, ok := g.folderInflight[key]; ok {
		g.folderMu.Unlock()
		select {
		case <-call.done:
			return call.id, call.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	call := &folderCall{done: make(chan struct{})}
	if g.folderInflight == nil {
		g.folderInflight = make(map[string]*folderCall)
	}
	g.folderInflight[key] = call
	g.folderMu.Unlock()

	id, err := g.ensureFolderUncached(ctx, parentID, name)

	g.folderMu.Lock()
	if err == nil {
		g.folders[key] = id
	}
	delete(g.folderInflight, key)
	call.id = id
	call.err = err
	close(call.done)
	g.folderMu.Unlock()
	return id, err
}

func (g *GDrive) preloadPacksShards(ctx context.Context) error {
	pageToken := ""
	loaded := make(map[string]string)
	for {
		q := fmt.Sprintf("'%s' in parents and mimeType='%s' and trashed=false", g.packsID, driveFolderMime)
		u := g.filesAPI + "?q=" + url.QueryEscape(q) + "&fields=nextPageToken,files(id,name)&pageSize=500" + g.listScope()
		if pageToken != "" {
			u += "&pageToken=" + url.QueryEscape(pageToken)
		}
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		})
		if err != nil {
			return err
		}
		var res struct {
			NextPageToken string `json:"nextPageToken"`
			Files         []struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"files"`
		}
		err = json.NewDecoder(resp.Body).Decode(&res)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
		for _, f := range res.Files {
			if f.Name != "" && f.ID != "" {
				loaded[g.packsID+"/"+f.Name] = f.ID
			}
		}
		if res.NextPageToken == "" {
			break
		}
		pageToken = res.NextPageToken
	}
	g.folderMu.Lock()
	for k, id := range loaded {
		g.folders[k] = id
	}
	g.packsShardsLoaded = true
	g.folderMu.Unlock()
	return nil
}

func (g *GDrive) ensureFolderUncached(ctx context.Context, parentID, name string) (string, error) {
	// Skip the search LIST if we already preloaded every existing shard under packs/ (saves 1 RTT/shard!).
	g.folderMu.Lock()
	skipSearch := parentID == g.packsID && g.packsShardsLoaded
	g.folderMu.Unlock()

	if !skipSearch {
		// Search first
		q := fmt.Sprintf("name='%s' and '%s' in parents and mimeType='%s' and trashed=false",
			strings.ReplaceAll(name, "'", "\\'"), parentID, driveFolderMime)
		u := g.filesAPI + "?q=" + url.QueryEscape(q) + "&fields=files(id)&pageSize=1" + g.listScope()
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		})
		if err != nil {
			return "", err
		}
		var listRes struct {
			Files []struct {
				ID string `json:"id"`
			} `json:"files"`
		}
		err = json.NewDecoder(resp.Body).Decode(&listRes)
		_ = resp.Body.Close()
		if err != nil {
			return "", err
		}
		if len(listRes.Files) > 0 {
			return listRes.Files[0].ID, nil
		}
	}

	// Create folder
	metaBody, _ := json.Marshal(map[string]any{
		"name":     name,
		"mimeType": driveFolderMime,
		"parents":  []string{parentID},
	})
	resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.filesAPI+"?fields=id&"+itemScope, bytes.NewReader(metaBody))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return req, nil
	})
	if err != nil {
		return "", err
	}
	var createRes struct {
		ID string `json:"id"`
	}
	err = json.NewDecoder(resp.Body).Decode(&createRes)
	_ = resp.Body.Close()
	if err != nil {
		return "", err
	}
	return createRes.ID, nil
}

func (g *GDrive) PutPack(ctx context.Context, packID string, data []byte) (string, error) {
	shard := "00"
	if len(packID) >= 2 {
		shard = packID[len(packID)-2:]
	}
	parentID, err := g.ensureFolder(ctx, g.packsID, shard)
	if err != nil {
		return "", err
	}
	return g.uploadBytes(ctx, parentID, packID+".hpk", data)
}

func (g *GDrive) PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (string, error) {
	if size < 0 {
		data, err := io.ReadAll(r)
		if err != nil {
			return "", err
		}
		return g.uploadBytes(ctx, g.metaID, name, data)
	}
	limit := g.multipartLimit
	if limit <= 0 {
		limit = 5 * 1024 * 1024
	}
	if size <= int64(limit) {
		data := make([]byte, size)
		if _, err := io.ReadFull(r, data); err != nil {
			return "", err
		}
		return g.uploadMultipart(ctx, g.metaID, name, data)
	}
	// Stream large snapshots (>5 MiB) in bounded chunks (<=8 MiB RAM) instead of io.ReadAll.
	const maxSnapChunk = 8 * 1024 * 1024
	chunkSz := g.resumableChunk
	if chunkSz <= 0 || chunkSz > maxSnapChunk {
		chunkSz = maxSnapChunk
	}
	return g.uploadResumableReader(ctx, g.metaID, name, r, size, chunkSz)
}

func (g *GDrive) uploadBytes(ctx context.Context, parentID, filename string, data []byte) (string, error) {
	limit := g.multipartLimit
	if limit <= 0 {
		limit = 5 * 1024 * 1024
	}
	if len(data) <= limit {
		return g.uploadMultipart(ctx, parentID, filename, data)
	}
	return g.uploadResumable(ctx, parentID, filename, data)
}

func (g *GDrive) uploadMultipart(ctx context.Context, parentID, filename string, data []byte) (string, error) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	h1 := make(textproto.MIMEHeader)
	h1.Set("Content-Type", "application/json; charset=UTF-8")
	p1, err := mw.CreatePart(h1)
	if err != nil {
		return "", err
	}
	_ = json.NewEncoder(p1).Encode(map[string]any{
		"name":    filename,
		"parents": []string{parentID},
	})

	h2 := make(textproto.MIMEHeader)
	h2.Set("Content-Type", "application/octet-stream")
	p2, err := mw.CreatePart(h2)
	if err != nil {
		return "", err
	}
	if _, err := p2.Write(data); err != nil {
		return "", err
	}
	if err := mw.Close(); err != nil {
		return "", err
	}

	raw := body.Bytes()
	ct := "multipart/related; boundary=" + mw.Boundary()
	resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.uploadAPI+"?uploadType=multipart&fields=id,size&"+itemScope, bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", ct)
		return req, nil
	})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var res struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return "", err
	}
	if res.ID == "" {
		return "", errors.New("gdrive multipart upload returned empty id")
	}
	g.stats.PutRequests.Add(1)
	g.stats.PutBytes.Add(int64(len(data)))
	return res.ID, nil
}

func (g *GDrive) uploadResumable(ctx context.Context, parentID, filename string, data []byte) (string, error) {
	chunkSz := g.resumableChunk
	if chunkSz <= 0 {
		chunkSz = resumableChunkBytes
	}
	if len(data) <= chunkSz+chunkSz/4 {
		chunkSz = len(data) // packs end up a little larger than their target; a request for the rest takes seconds
	}
	return g.uploadChunks(ctx, parentID, filename, int64(len(data)), int64(chunkSz), func(off, n int64) ([]byte, error) {
		return data[off : off+n], nil
	})
}

func (g *GDrive) uploadResumableReader(ctx context.Context, parentID, filename string, r io.Reader, total int64, chunkSz int) (string, error) {
	if total <= 0 {
		return g.uploadMultipart(ctx, parentID, filename, nil)
	}
	if chunkSz <= 0 {
		chunkSz = resumableChunkBytes
	}
	buf := make([]byte, min(int64(chunkSz), total))
	return g.uploadChunks(ctx, parentID, filename, total, int64(chunkSz), func(_, n int64) ([]byte, error) {
		_, err := io.ReadFull(r, buf[:n])
		return buf[:n], err
	})
}

// uploadChunks runs a resumable upload. read is called once for each chunk, in order.
func (g *GDrive) uploadChunks(ctx context.Context, parentID, filename string, total, chunkSz int64, read func(off, n int64) ([]byte, error)) (string, error) {
	metaBody, _ := json.Marshal(map[string]any{
		"name":    filename,
		"parents": []string{parentID},
	})
	initResp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.uploadAPI+"?uploadType=resumable&fields=id,size&"+itemScope, bytes.NewReader(metaBody))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json; charset=UTF-8")
		req.Header.Set("X-Upload-Content-Type", "application/octet-stream")
		req.Header.Set("X-Upload-Content-Length", fmt.Sprintf("%d", total))
		return req, nil
	})
	if err != nil {
		return "", err
	}
	uploadURI := initResp.Header.Get("Location")
	_ = initResp.Body.Close()
	if uploadURI == "" {
		return "", errors.New("gdrive resumable init missing Location header")
	}

	for off := int64(0); off < total; {
		want := min(chunkSz, total-off)
		chunk, err := read(off, want)
		if err != nil {
			return "", fmt.Errorf("resumable read chunk at %d: %w", off, err)
		}
		end := off + want
		cr := fmt.Sprintf("bytes %d-%d/%d", off, end-1, total)
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURI, bytes.NewReader(chunk))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/octet-stream")
			req.Header.Set("Content-Range", cr)
			req.ContentLength = want
			return req, nil
		})
		if err != nil {
			return "", fmt.Errorf("resumable chunk %s: %w", cr, err)
		}
		if resp.StatusCode == 308 {
			_ = resp.Body.Close()
			off = end
			continue
		}
		defer resp.Body.Close()
		var res struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
			return "", err
		}
		if res.ID == "" {
			return "", errors.New("gdrive resumable upload returned empty id")
		}
		g.stats.PutRequests.Add(1)
		g.stats.PutBytes.Add(total)
		return res.ID, nil
	}
	return "", errors.New("resumable upload loop exited without completion")
}

func (g *GDrive) GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error) {
	u := g.filesAPI + "/" + url.PathEscape(remoteID) + "?alt=media&" + itemScope
	const maxAttempts = 5
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			if err != nil {
				return nil, err
			}
			if length >= 0 {
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
			}
			return req, nil
		})
		if err != nil {
			return nil, err
		}
		var b []byte
		if length >= 0 {
			buf := bytes.NewBuffer(make([]byte, 0, length))
			_, err = io.Copy(buf, resp.Body)
			b = buf.Bytes()
		} else {
			b, err = io.ReadAll(resp.Body)
		}
		_ = resp.Body.Close()
		if err == nil && (length < 0 || int64(len(b)) == length) {
			g.stats.GetRequests.Add(1)
			g.stats.GetBytes.Add(int64(len(b)))
			return b, nil
		}
		if err == nil {
			lastErr = fmt.Errorf("short read from gdrive %s: got %d want %d", remoteID, len(b), length)
		} else {
			lastErr = err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		g.stats.Retries.Add(1)
		base := g.backoffBase
		if base <= 0 {
			base = 250 * time.Millisecond
		}
		t := time.NewTimer(base << attempt)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
	return nil, lastErr
}

func (g *GDrive) Trash(ctx context.Context, remoteID string) error {
	u := g.filesAPI + "/" + url.PathEscape(remoteID) + "?" + itemScope
	body := []byte(`{"trashed":true}`)
	resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPatch, u, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return req, nil
	})
	if err != nil && !isGone(err) {
		return err
	}
	if err == nil {
		_ = resp.Body.Close()
	}
	g.invalidateSyncListCache()
	return nil
}

// lookupFolderDriveID returns the Shared Drive that folderID belongs to, or "" when the folder
// is in My Drive or in a folder shared with the account.
func (g *GDrive) lookupFolderDriveID(ctx context.Context, folderID string) (string, error) {
	u := g.filesAPI + "/" + url.PathEscape(folderID) + "?fields=driveId&" + itemScope
	resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		DriveID string `json:"driveId"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("decode driveId: %w", err)
	}
	return out.DriveID, nil
}

// isForbidden reports a 403 that is not a rate limit, such as a Shared Drive Content manager
// calling files.delete, which needs the Manager role.
func isForbidden(err error) bool {
	var de *driveError
	return errors.As(err, &de) && de.status == http.StatusForbidden &&
		!strings.Contains(de.body, "RateLimit") && !strings.Contains(de.body, "rateLimit")
}

// Delete removes an item permanently. Shared Drive Content managers cannot delete (403), but
// they can trash, so a 403 falls back to Trash.
func (g *GDrive) Delete(ctx context.Context, remoteID string) error {
	u := g.filesAPI + "/" + url.PathEscape(remoteID) + "?" + itemScope
	resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	})
	if err != nil {
		if isGone(err) {
			g.invalidateSyncListCache()
			return nil
		}
		if isForbidden(err) {
			return g.Trash(ctx, remoteID)
		}
		return err
	}
	_ = resp.Body.Close()
	g.invalidateSyncListCache()
	return nil
}

func (g *GDrive) invalidateSyncListCache() {
	g.syncListMu.Lock()
	g.syncListCache = nil
	g.syncListCachedAt = time.Time{}
	g.syncListMu.Unlock()
}

func (g *GDrive) ListSnapshots(ctx context.Context) ([]SnapshotInfo, error) {
	var out []SnapshotInfo
	pageToken := ""
	q := fmt.Sprintf("'%s' in parents and trashed=false", g.metaID)
	for {
		u := g.filesAPI + "?q=" + url.QueryEscape(q) + "&orderBy=name+desc&fields=nextPageToken,files(id,name,size,modifiedTime)&pageSize=1000" + g.listScope()
		if pageToken != "" {
			u += "&pageToken=" + url.QueryEscape(pageToken)
		}
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		})
		if err != nil {
			return nil, err
		}
		var listRes struct {
			NextPageToken string `json:"nextPageToken"`
			Files         []struct {
				ID           string `json:"id"`
				Name         string `json:"name"`
				Size         int64  `json:"size,string"`
				ModifiedTime string `json:"modifiedTime"`
			} `json:"files"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&listRes)
		_ = resp.Body.Close()
		if decErr != nil {
			return nil, decErr
		}
		for _, f := range listRes.Files {
			mt, _ := time.Parse(time.RFC3339, f.ModifiedTime)
			out = append(out, SnapshotInfo{
				Name:     f.Name,
				RemoteID: f.ID,
				Size:     f.Size,
				ModTime:  mt,
			})
		}
		if listRes.NextPageToken == "" {
			break
		}
		pageToken = listRes.NextPageToken
	}
	return out, nil
}

// ListPacks enumerates all non-trashed .hpk files across all shard folders under packs/.
func (g *GDrive) ListPacks(ctx context.Context) ([]SnapshotInfo, error) {
	var shardIDs []string
	pageToken := ""
	for {
		q := fmt.Sprintf("'%s' in parents and mimeType='%s' and trashed=false", g.packsID, driveFolderMime)
		u := g.filesAPI + "?q=" + url.QueryEscape(q) + "&fields=nextPageToken,files(id)&pageSize=500" + g.listScope()
		if pageToken != "" {
			u += "&pageToken=" + url.QueryEscape(pageToken)
		}
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		})
		if err != nil {
			return nil, err
		}
		var res struct {
			NextPageToken string                `json:"nextPageToken"`
			Files         []struct{ ID string } `json:"files"`
		}
		err = json.NewDecoder(resp.Body).Decode(&res)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		for _, f := range res.Files {
			shardIDs = append(shardIDs, f.ID)
		}
		if res.NextPageToken == "" {
			break
		}
		pageToken = res.NextPageToken
	}

	if len(shardIDs) == 0 {
		return nil, nil
	}

	lctx, lcancel := context.WithCancel(ctx)
	defer lcancel()
	ch := make(chan string, len(shardIDs))
	for _, sid := range shardIDs {
		ch <- sid
	}
	close(ch)

	var (
		outMu    sync.Mutex
		out      []SnapshotInfo
		firstErr error
		wg       sync.WaitGroup
	)
	workers := min(16, len(shardIDs))
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sid := range ch {
				if lctx.Err() != nil {
					return
				}
				pt := ""
				var local []SnapshotInfo
				for {
					q := fmt.Sprintf("'%s' in parents and trashed=false", sid)
					u := g.filesAPI + "?q=" + url.QueryEscape(q) + "&fields=nextPageToken,files(id,name,size,modifiedTime)&pageSize=500" + g.listScope()
					if pt != "" {
						u += "&pageToken=" + url.QueryEscape(pt)
					}
					resp, err := g.doWithRetry(lctx, func() (*http.Request, error) {
						return http.NewRequestWithContext(lctx, http.MethodGet, u, nil)
					})
					if err != nil {
						outMu.Lock()
						if firstErr == nil {
							firstErr = err
							lcancel()
						}
						outMu.Unlock()
						return
					}
					var res struct {
						NextPageToken string `json:"nextPageToken"`
						Files         []struct {
							ID           string `json:"id"`
							Name         string `json:"name"`
							Size         int64  `json:"size,string"`
							ModifiedTime string `json:"modifiedTime"`
						} `json:"files"`
					}
					err = json.NewDecoder(resp.Body).Decode(&res)
					_ = resp.Body.Close()
					if err != nil {
						outMu.Lock()
						if firstErr == nil {
							firstErr = err
							lcancel()
						}
						outMu.Unlock()
						return
					}
					for _, f := range res.Files {
						if !strings.HasSuffix(f.Name, ".hpk") {
							continue
						}
						mt, _ := time.Parse(time.RFC3339, f.ModifiedTime)
						local = append(local, SnapshotInfo{
							Name:     f.Name,
							RemoteID: f.ID,
							Size:     f.Size,
							ModTime:  mt,
						})
					}
					if res.NextPageToken == "" {
						break
					}
					pt = res.NextPageToken
				}
				if len(local) > 0 {
					outMu.Lock()
					out = append(out, local...)
					outMu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

func encodeSyncDriveName(objPath string) string {
	return strings.ReplaceAll(strings.TrimPrefix(objPath, "/"), "/", "__")
}

func decodeSyncDriveName(name string) string {
	return strings.ReplaceAll(name, "__", "/")
}

func (g *GDrive) ensureSyncFolder(ctx context.Context) (string, error) {
	g.folderMu.Lock()
	sid := g.syncID
	g.folderMu.Unlock()
	if sid != "" {
		return sid, nil
	}
	sid, err := g.ensureFolder(ctx, g.rootID, "sync")
	if err != nil {
		return "", err
	}
	g.folderMu.Lock()
	g.syncID = sid
	g.folderMu.Unlock()
	return sid, nil
}

// PutObject uploads an encrypted sync metadata object (journal/checkpoint/heartbeat) into vault/sync/.
func (g *GDrive) PutObject(ctx context.Context, objPath string, data []byte) (string, error) {
	sid, err := g.ensureSyncFolder(ctx)
	if err != nil {
		return "", err
	}
	rid, err := g.uploadBytes(ctx, sid, encodeSyncDriveName(objPath), data)
	if err == nil {
		g.invalidateSyncListCache()
	}
	return rid, err
}

func (g *GDrive) listAllSyncObjects(ctx context.Context) ([]SnapshotInfo, error) {
	g.syncListMu.Lock()
	if g.syncListCache != nil && time.Since(g.syncListCachedAt) < 2*time.Second {
		cp := make([]SnapshotInfo, len(g.syncListCache))
		copy(cp, g.syncListCache)
		g.syncListMu.Unlock()
		return cp, nil
	}
	if call := g.syncListInflight; call != nil {
		g.syncListMu.Unlock()
		select {
		case <-call.done:
			if call.err != nil {
				return nil, call.err
			}
			cp := make([]SnapshotInfo, len(call.res))
			copy(cp, call.res)
			return cp, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &syncListCall{done: make(chan struct{})}
	g.syncListInflight = call
	g.syncListMu.Unlock()

	var all []SnapshotInfo
	var listErr error
	sid, err := g.ensureSyncFolder(ctx)
	if err != nil {
		listErr = err
	} else {
		pageToken := ""
		for {
			q := fmt.Sprintf("'%s' in parents and trashed=false", sid)
			u := g.filesAPI + "?q=" + url.QueryEscape(q) + "&fields=nextPageToken,files(id,name,size,modifiedTime)&pageSize=500" + g.listScope()
			if pageToken != "" {
				u += "&pageToken=" + url.QueryEscape(pageToken)
			}
			resp, rerr := g.doWithRetry(ctx, func() (*http.Request, error) {
				return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			})
			if rerr != nil {
				listErr = rerr
				break
			}
			var res struct {
				NextPageToken string `json:"nextPageToken"`
				Files         []struct {
					ID           string `json:"id"`
					Name         string `json:"name"`
					Size         int64  `json:"size,string"`
					ModifiedTime string `json:"modifiedTime"`
				} `json:"files"`
			}
			derr := json.NewDecoder(resp.Body).Decode(&res)
			_ = resp.Body.Close()
			if derr != nil {
				listErr = derr
				break
			}
			for _, f := range res.Files {
				mt, _ := time.Parse(time.RFC3339, f.ModifiedTime)
				all = append(all, SnapshotInfo{
					Name:     decodeSyncDriveName(f.Name),
					RemoteID: f.ID,
					Size:     f.Size,
					ModTime:  mt,
				})
			}
			if res.NextPageToken == "" {
				break
			}
			pageToken = res.NextPageToken
		}
	}

	call.res = all
	call.err = listErr
	g.syncListMu.Lock()
	g.syncListInflight = nil
	if listErr == nil {
		g.syncListCache = all
		g.syncListCachedAt = time.Now()
	}
	g.syncListMu.Unlock()
	close(call.done)

	if listErr != nil {
		return nil, listErr
	}
	cp := make([]SnapshotInfo, len(all))
	copy(cp, all)
	return cp, nil
}

// ListObjects lists all non-trashed sync objects under vault/sync/ matching prefix.
// Coalesces concurrent/back-to-back prefix listings into 1 Google Drive HTTP call.
func (g *GDrive) ListObjects(ctx context.Context, prefix string) ([]SnapshotInfo, error) {
	all, err := g.listAllSyncObjects(ctx)
	if err != nil {
		return nil, err
	}
	cleanPfx := strings.TrimPrefix(prefix, "/")
	if cleanPfx == "" {
		return all, nil
	}
	out := make([]SnapshotInfo, 0, len(all))
	for _, item := range all {
		if strings.HasPrefix(item.Name, cleanPfx) {
			out = append(out, item)
		}
	}
	return out, nil
}

// PollSyncChanges uses Google Drive's native changes.list API so multi-device polling takes 1 HTTP GET.
func (g *GDrive) PollSyncChanges(ctx context.Context, pageToken string) (string, []SnapshotInfo, bool, error) {
	sid, err := g.ensureSyncFolder(ctx)
	if err != nil {
		return "", nil, false, err
	}
	changesAPI := strings.TrimSuffix(g.filesAPI, "/files") + "/changes"
	if pageToken == "" {
		u := changesAPI + "/startPageToken?" + itemScope + g.driveIDParam()
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		})
		if err != nil {
			return "", nil, false, err
		}
		var res struct {
			StartPageToken string `json:"startPageToken"`
		}
		err = json.NewDecoder(resp.Body).Decode(&res)
		_ = resp.Body.Close()
		if err != nil {
			return "", nil, false, err
		}
		return res.StartPageToken, nil, false, nil
	}

	var out []SnapshotInfo
	curTok := pageToken
	for {
		u := changesAPI + "?pageToken=" + url.QueryEscape(curTok) +
			"&fields=nextPageToken,newStartPageToken,changes(removed,file(id,name,parents,size,modifiedTime,trashed))&pageSize=500" +
			"&" + itemScope + "&includeItemsFromAllDrives=true" + g.driveIDParam()
		resp, err := g.doWithRetry(ctx, func() (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		})
		if err != nil {
			return "", nil, false, err
		}
		var res struct {
			NextPageToken     string `json:"nextPageToken"`
			NewStartPageToken string `json:"newStartPageToken"`
			Changes           []struct {
				Removed bool `json:"removed"`
				File    *struct {
					ID           string   `json:"id"`
					Name         string   `json:"name"`
					Parents      []string `json:"parents"`
					Size         int64    `json:"size,string"`
					ModifiedTime string   `json:"modifiedTime"`
					Trashed      bool     `json:"trashed"`
				} `json:"file"`
			} `json:"changes"`
		}
		err = json.NewDecoder(resp.Body).Decode(&res)
		_ = resp.Body.Close()
		if err != nil {
			return "", nil, false, err
		}
		for _, ch := range res.Changes {
			if ch.Removed || ch.File == nil || ch.File.Trashed {
				continue
			}
			inSync := false
			for _, p := range ch.File.Parents {
				if p == sid {
					inSync = true
					break
				}
			}
			if !inSync {
				continue
			}
			mt, _ := time.Parse(time.RFC3339, ch.File.ModifiedTime)
			out = append(out, SnapshotInfo{
				Name:     decodeSyncDriveName(ch.File.Name),
				RemoteID: ch.File.ID,
				Size:     ch.File.Size,
				ModTime:  mt,
			})
		}
		if res.NextPageToken != "" {
			curTok = res.NextPageToken
			continue
		}
		if res.NewStartPageToken != "" {
			return res.NewStartPageToken, out, false, nil
		}
		return curTok, out, false, nil
	}
}

// VaultRootID returns the Drive folder ID of the vault root (for cleanup/inspection).
func (g *GDrive) VaultRootID() string { return g.rootID }
