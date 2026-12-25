// harshcloud is a deterministic local high-latency, rate-limited, bandwidth-shaped
// cloud object storage emulator for reproducible Hollow vs rclone benchmarking.
//
// Both protocol endpoints (/drive/v3/... for Hollow's GDrive client and /webdav/...
// for rclone mount + crypt) pass through the EXACT same RTT, RPS quota, and bandwidth
// token-bucket shaper, with zero external network variance.
package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"log"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
)

type shaper struct {
	rtt    time.Duration
	rpsLim *rate.Limiter
	bwLim  *rate.Limiter

	requests atomic.Int64
	getReqs  atomic.Int64
	putReqs  atomic.Int64
	delReqs  atomic.Int64
	listReqs atomic.Int64
	rxBytes  atomic.Int64
	txBytes  atomic.Int64
}

func newShaper(rtt time.Duration, rps float64, bwMbps float64) *shaper {
	var rpsLim *rate.Limiter
	if rps > 0 {
		burst := int(rps)
		if burst < 1 {
			burst = 1
		}
		rpsLim = rate.NewLimiter(rate.Limit(rps), burst)
	}
	var bwLim *rate.Limiter
	if bwMbps > 0 {
		bps := (bwMbps * 1000 * 1000) / 8.0
		burst := max(int(bps/4), 256*1024)
		bwLim = rate.NewLimiter(rate.Limit(bps), burst)
	}
	return &shaper{rtt: rtt, rpsLim: rpsLim, bwLim: bwLim}
}

func (s *shaper) throttleBytes(ctx context.Context, n int) error {
	if s.bwLim == nil || n <= 0 {
		return nil
	}
	const step = 64 * 1024
	for rem := n; rem > 0; {
		take := min(rem, step)
		if err := s.bwLim.WaitN(ctx, take); err != nil {
			return err
		}
		rem -= take
	}
	return nil
}

type shapedBody struct {
	ctx    context.Context
	rc     io.ReadCloser
	shaper *shaper
}

func (b *shapedBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if n > 0 {
		b.shaper.rxBytes.Add(int64(n))
		_ = b.shaper.throttleBytes(b.ctx, n)
	}
	return n, err
}

func (b *shapedBody) Close() error { return b.rc.Close() }

type shapedResponseWriter struct {
	http.ResponseWriter
	ctx    context.Context
	shaper *shaper
}

func (w *shapedResponseWriter) Write(p []byte) (int, error) {
	if err := w.shaper.throttleBytes(w.ctx, len(p)); err != nil {
		return 0, err
	}
	n, err := w.ResponseWriter.Write(p)
	if n > 0 {
		w.shaper.txBytes.Add(int64(n))
	}
	return n, err
}

func (s *shaper) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/_") {
			next.ServeHTTP(w, r)
			return
		}
		if r.Method == "OPTIONS" {
			next.ServeHTTP(w, r)
			return
		}
		s.requests.Add(1)
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			if strings.Contains(r.URL.RawQuery, "q=") || strings.Contains(r.URL.RawQuery, "list-type=") || strings.HasSuffix(r.URL.Path, "/") {
				s.listReqs.Add(1)
			} else {
				s.getReqs.Add(1)
			}
		case http.MethodPost, http.MethodPut:
			if r.URL.Query().Has("delete") {
				s.delReqs.Add(1)
			} else {
				s.putReqs.Add(1)
			}
		case http.MethodDelete, http.MethodPatch:
			s.delReqs.Add(1)
		case "PROPFIND":
			s.listReqs.Add(1)
		case "MKCOL", "MOVE":
			s.putReqs.Add(1)
		}

		if s.rpsLim != nil {
			if err := s.rpsLim.Wait(r.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusRequestTimeout)
				return
			}
		}
		if s.rtt > 0 {
			timer := time.NewTimer(s.rtt)
			select {
			case <-r.Context().Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if r.Body != nil {
			r.Body = &shapedBody{ctx: r.Context(), rc: r.Body, shaper: s}
		}
		sw := &shapedResponseWriter{ResponseWriter: w, ctx: r.Context(), shaper: s}
		next.ServeHTTP(sw, r)
	})
}

func (s *shaper) statsJSON() map[string]int64 {
	return map[string]int64{
		"requests":  s.requests.Load(),
		"get_reqs":  s.getReqs.Load(),
		"put_reqs":  s.putReqs.Load(),
		"del_reqs":  s.delReqs.Load(),
		"list_reqs": s.listReqs.Load(),
		"rx_bytes":  s.rxBytes.Load(),
		"tx_bytes":  s.txBytes.Load(),
	}
}

func (s *shaper) reset() {
	s.requests.Store(0)
	s.getReqs.Store(0)
	s.putReqs.Store(0)
	s.delReqs.Store(0)
	s.listReqs.Store(0)
	s.rxBytes.Store(0)
	s.txBytes.Store(0)
}

type driveItem struct {
	ID       string
	Name     string
	MimeType string
	Parent   string
	Trashed  bool
	Size     int64
	ModTime  time.Time
	DataPath string
}

type driveSession struct {
	Name   string
	Parent string
	Buf    bytes.Buffer
}

type driveServer struct {
	mu       sync.RWMutex
	rootDir  string
	items    map[string]*driveItem
	sessions map[string]*driveSession
}

func newDriveServer(rootDir string) *driveServer {
	_ = os.MkdirAll(rootDir, 0o700)
	return &driveServer{
		rootDir:  rootDir,
		items:    make(map[string]*driveItem),
		sessions: make(map[string]*driveSession),
	}
}

func randID() string {
	var b [10]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

var (
	reNameEq   = regexp.MustCompile(`name='([^']+)'`)
	reParentIn = regexp.MustCompile(`'([^']+)' in parents`)
	reFolder   = regexp.MustCompile(`mimeType='application/vnd\.google-apps\.folder'`)
)

func (d *driveServer) handleUpload(w http.ResponseWriter, r *http.Request) {
	if sid := r.URL.Query().Get("upload_id"); sid != "" && r.Method == http.MethodPut {
		chunk, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		d.mu.Lock()
		sess, ok := d.sessions[sid]
		if !ok {
			d.mu.Unlock()
			http.Error(w, "unknown session", 404)
			return
		}
		sess.Buf.Write(chunk)
		cr := r.Header.Get("Content-Range")
		done := true
		if strings.HasPrefix(cr, "bytes ") {
			spec := strings.TrimPrefix(cr, "bytes ")
			parts := strings.Split(spec, "/")
			if len(parts) == 2 && parts[1] != "*" {
				rng := strings.Split(parts[0], "-")
				if len(rng) == 2 {
					var end, total int64
					fmt.Sscanf(rng[1], "%d", &end)
					fmt.Sscanf(parts[1], "%d", &total)
					if end+1 < total {
						done = false
					}
				}
			}
		}
		if !done {
			d.mu.Unlock()
			w.WriteHeader(308)
			return
		}
		data := append([]byte(nil), sess.Buf.Bytes()...)
		name, parent := sess.Name, sess.Parent
		delete(d.sessions, sid)
		d.mu.Unlock()

		item := d.saveFile(name, parent, data)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": item.ID, "size": fmt.Sprintf("%d", item.Size)})
		return
	}

	uploadType := r.URL.Query().Get("uploadType")
	if uploadType == "resumable" && r.Method == http.MethodPost {
		var meta struct {
			Name    string   `json:"name"`
			Parents []string `json:"parents"`
		}
		_ = json.NewDecoder(r.Body).Decode(&meta)
		par := "root"
		if len(meta.Parents) > 0 {
			par = meta.Parents[0]
		}
		sid := randID()
		d.mu.Lock()
		d.sessions[sid] = &driveSession{Name: meta.Name, Parent: par}
		d.mu.Unlock()
		w.Header().Set("Location", fmt.Sprintf("http://%s/upload/drive/v3/files?uploadType=resumable&upload_id=%s", r.Host, sid))
		w.WriteHeader(200)
		return
	}

	if uploadType == "multipart" && r.Method == http.MethodPost {
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		var meta struct {
			Name    string   `json:"name"`
			Parents []string `json:"parents"`
		}
		var data []byte
		for {
			part, perr := mr.NextPart()
			if perr == io.EOF {
				break
			}
			if perr != nil {
				http.Error(w, perr.Error(), 400)
				return
			}
			b, _ := io.ReadAll(part)
			if strings.Contains(part.Header.Get("Content-Type"), "application/json") {
				_ = json.Unmarshal(b, &meta)
			} else {
				data = b
			}
		}
		par := "root"
		if len(meta.Parents) > 0 {
			par = meta.Parents[0]
		}
		item := d.saveFile(meta.Name, par, data)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": item.ID, "size": fmt.Sprintf("%d", item.Size)})
		return
	}
	http.Error(w, "unsupported upload", 400)
}

func (d *driveServer) saveFile(name, parent string, data []byte) *driveItem {
	id := randID()
	dp := filepath.Join(d.rootDir, id)
	_ = os.WriteFile(dp, data, 0o600)
	it := &driveItem{
		ID:       id,
		Name:     name,
		MimeType: "application/octet-stream",
		Parent:   parent,
		Size:     int64(len(data)),
		ModTime:  time.Now().UTC(),
		DataPath: dp,
	}
	d.mu.Lock()
	d.items[id] = it
	d.mu.Unlock()
	return it
}

func (d *driveServer) handleFiles(w http.ResponseWriter, r *http.Request) {
	rel := strings.TrimPrefix(r.URL.Path, "/drive/v3/files")
	rel = strings.TrimPrefix(rel, "/")

	if rel == "" {
		if r.Method == http.MethodPost {
			var body struct {
				Name     string   `json:"name"`
				MimeType string   `json:"mimeType"`
				Parents  []string `json:"parents"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			par := "root"
			if len(body.Parents) > 0 {
				par = body.Parents[0]
			}
			id := randID()
			d.mu.Lock()
			d.items[id] = &driveItem{
				ID:       id,
				Name:     body.Name,
				MimeType: body.MimeType,
				Parent:   par,
				ModTime:  time.Now().UTC(),
			}
			d.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"id": id})
			return
		}
		if r.Method == http.MethodGet {
			q := r.URL.Query().Get("q")
			wantName := ""
			if m := reNameEq.FindStringSubmatch(q); len(m) == 2 {
				wantName = strings.ReplaceAll(m[1], `\'`, `'`)
			}
			wantParent := make(map[string]bool)
			for _, m := range reParentIn.FindAllStringSubmatch(q, -1) {
				wantParent[m[1]] = true
			}
			wantFolder := reFolder.MatchString(q)
			wantNotTrashed := strings.Contains(q, "trashed=false")

			d.mu.RLock()
			var list []*driveItem
			for _, it := range d.items {
				if wantNotTrashed && it.Trashed {
					continue
				}
				if len(wantParent) > 0 && !wantParent[it.Parent] {
					continue
				}
				if wantName != "" && it.Name != wantName {
					continue
				}
				if wantFolder && it.MimeType != "application/vnd.google-apps.folder" {
					continue
				}
				list = append(list, it)
			}
			d.mu.RUnlock()
			sort.Slice(list, func(i, j int) bool { return list[i].Name > list[j].Name })
			files := make([]map[string]any, 0, len(list))
			for _, it := range list {
				files = append(files, map[string]any{
					"id":           it.ID,
					"name":         it.Name,
					"size":         fmt.Sprintf("%d", it.Size),
					"modifiedTime": it.ModTime.Format(time.RFC3339Nano),
				})
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"files": files})
			return
		}
	}

	id, _ := url.PathUnescape(rel)
	switch r.Method {
	case http.MethodGet:
		d.mu.RLock()
		it, ok := d.items[id]
		d.mu.RUnlock()
		if !ok || it.DataPath == "" {
			http.Error(w, "not found", 404)
			return
		}
		f, err := os.Open(it.DataPath)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		defer f.Close()
		http.ServeContent(w, r, it.Name, it.ModTime, f)
	case http.MethodPatch:
		var body struct {
			Trashed bool `json:"trashed"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		d.mu.Lock()
		if it, ok := d.items[id]; ok {
			it.Trashed = body.Trashed
		}
		d.mu.Unlock()
		w.WriteHeader(200)
	case http.MethodDelete:
		d.mu.Lock()
		if it, ok := d.items[id]; ok {
			if it.DataPath != "" {
				_ = os.Remove(it.DataPath)
			}
			delete(d.items, id)
		}
		d.mu.Unlock()
		w.WriteHeader(204)
	default:
		http.Error(w, "method not allowed", 405)
	}
}

type davServer struct {
	rootDir string
}

func (d *davServer) resolve(urlPath string) (string, string, error) {
	rel := strings.TrimPrefix(urlPath, "/webdav")
	clean := path.Clean("/" + rel)
	if strings.Contains(clean, "..") {
		return "", "", fmt.Errorf("bad path")
	}
	return filepath.Join(d.rootDir, filepath.FromSlash(strings.TrimPrefix(clean, "/"))), clean, nil
}

func (d *davServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	abs, clean, err := d.resolve(r.URL.Path)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	switch r.Method {
	case http.MethodOptions:
		w.Header().Set("DAV", "1, 2")
		w.Header().Set("Allow", "OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, PROPFIND, MOVE")
		w.WriteHeader(200)
	case "MKCOL":
		if err := os.MkdirAll(abs, 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(201)
	case http.MethodPut:
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		tmp := abs + ".davtmp." + randID()
		f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_, cerr := io.Copy(f, r.Body)
		_ = f.Close()
		if cerr != nil {
			_ = os.Remove(tmp)
			http.Error(w, cerr.Error(), 500)
			return
		}
		if err := os.Rename(tmp, abs); err != nil {
			_ = os.Remove(tmp)
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(201)
	case http.MethodGet, http.MethodHead:
		f, err := os.Open(abs)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil || fi.IsDir() {
			http.Error(w, "not found", 404)
			return
		}
		http.ServeContent(w, r, fi.Name(), fi.ModTime(), f)
	case http.MethodDelete:
		if err := os.RemoveAll(abs); err != nil && !os.IsNotExist(err) {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(204)
	case "MOVE":
		destRaw := r.Header.Get("Destination")
		du, err := url.Parse(destRaw)
		if err != nil {
			http.Error(w, "bad dest", 400)
			return
		}
		dstAbs, _, err := d.resolve(du.Path)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		_ = os.MkdirAll(filepath.Dir(dstAbs), 0o755)
		if err := os.Rename(abs, dstAbs); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(201)
	case "PROPFIND":
		fi, err := os.Stat(abs)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		depth := r.Header.Get("Depth")
		var buf bytes.Buffer
		buf.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`)
		writeResp := func(href string, info os.FileInfo) {
			if info.IsDir() && !strings.HasSuffix(href, "/") {
				href += "/"
			}
			var escHref bytes.Buffer
			_ = xml.EscapeText(&escHref, []byte(href))
			buf.WriteString(`<D:response><D:href>`)
			buf.Write(escHref.Bytes())
			buf.WriteString(`</D:href><D:propstat><D:prop>`)
			if info.IsDir() {
				buf.WriteString(`<D:resourcetype><D:collection/></D:resourcetype>`)
			} else {
				buf.WriteString(`<D:resourcetype/>`)
				fmt.Fprintf(&buf, `<D:getcontentlength>%d</D:getcontentlength>`, info.Size())
			}
			fmt.Fprintf(&buf, `<D:getlastmodified>%s</D:getlastmodified>`, info.ModTime().UTC().Format(http.TimeFormat))
			buf.WriteString(`</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)
		}
		baseHref := "/webdav"
		if clean != "/" {
			baseHref = "/webdav" + escapeURLPath(clean)
		}
		writeResp(baseHref, fi)
		if fi.IsDir() && depth != "0" {
			entries, _ := os.ReadDir(abs)
			for _, e := range entries {
				if strings.Contains(e.Name(), ".davtmp.") {
					continue
				}
				ci, err := e.Info()
				if err != nil {
					continue
				}
				childClean := path.Join(clean, e.Name())
				writeResp("/webdav"+escapeURLPath(childClean), ci)
			}
		}
		buf.WriteString(`</D:multistatus>`)
		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.WriteHeader(207)
		_, _ = w.Write(buf.Bytes())
	default:
		http.Error(w, "method not allowed", 405)
	}
}

func escapeURLPath(p string) string {
	parts := strings.Split(p, "/")
	for i, s := range parts {
		parts[i] = url.PathEscape(s)
	}
	return strings.Join(parts, "/")
}

// =========================================================================
// Minimal Path-Style S3 Server (for JuiceFS, rclone S3, s3fs-fuse)
// =========================================================================

type s3Server struct {
	rootDir string
	mpDir   string
	mu      sync.Mutex
}

func newS3Server(rootDir string) *s3Server {
	mp := filepath.Join(rootDir, "_multipart")
	_ = os.MkdirAll(rootDir, 0o700)
	_ = os.MkdirAll(mp, 0o700)
	return &s3Server{rootDir: rootDir, mpDir: mp}
}

func (s *s3Server) bucketDir(bucket string) string {
	return filepath.Join(s.rootDir, "b_"+bucket)
}

func (s *s3Server) objPath(bucket, key string) (string, error) {
	clean := path.Clean("/" + key)
	if strings.Contains(clean, "..") {
		return "", fmt.Errorf("invalid key")
	}
	return filepath.Join(s.bucketDir(bucket), filepath.FromSlash(strings.TrimPrefix(clean, "/"))), nil
}

func writeS3Error(w http.ResponseWriter, code int, errCode, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(code)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, errCode, msg)
}

func (s *s3Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	if trimmed == "" {
		// ListBuckets
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Buckets></Buckets></ListAllMyBucketsResult>`))
		return
	}
	parts := strings.SplitN(trimmed, "/", 2)
	bucket := parts[0]
	key := ""
	if len(parts) == 2 {
		key = parts[1]
	}
	bDir := s.bucketDir(bucket)
	q := r.URL.Query()

	// Bucket-level operations
	if key == "" {
		switch r.Method {
		case http.MethodPut:
			_ = os.MkdirAll(bDir, 0o755)
			w.WriteHeader(200)
			return
		case http.MethodHead:
			_ = os.MkdirAll(bDir, 0o755)
			w.WriteHeader(200)
			return
		case http.MethodPost:
			if q.Has("delete") {
				s.handleBatchDelete(w, r, bucket)
				return
			}
			w.WriteHeader(200)
			return
		case http.MethodGet:
			if q.Has("location") {
				w.Header().Set("Content-Type", "application/xml")
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`))
				return
			}
			s.handleListObjects(w, r, bucket)
			return
		default:
			writeS3Error(w, 405, "MethodNotAllowed", "method not allowed")
			return
		}
	}

	// Object-level multipart operations
	if q.Has("uploads") && r.Method == http.MethodPost {
		uid := randID()
		_ = os.MkdirAll(filepath.Join(s.mpDir, uid), 0o700)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`,
			xmlEscape(bucket), xmlEscape(key), uid)
		return
	}
	if uid := q.Get("uploadId"); uid != "" {
		switch r.Method {
		case http.MethodPut:
			pnum, err := strconv.Atoi(q.Get("partNumber"))
			if err != nil || pnum < 1 {
				writeS3Error(w, 400, "InvalidArgument", "bad partNumber")
				return
			}
			partFile := filepath.Join(s.mpDir, uid, fmt.Sprintf("%06d", pnum))
			f, err := os.Create(partFile)
			if err != nil {
				writeS3Error(w, 500, "InternalError", err.Error())
				return
			}
			h := md5.New()
			_, cerr := io.Copy(io.MultiWriter(f, h), r.Body)
			_ = f.Close()
			if cerr != nil {
				writeS3Error(w, 500, "InternalError", cerr.Error())
				return
			}
			w.Header().Set("ETag", `"`+hex.EncodeToString(h.Sum(nil))+`"`)
			w.WriteHeader(200)
			return
		case http.MethodPost:
			// CompleteMultipartUpload
			_, _ = io.Copy(io.Discard, r.Body)
			abs, err := s.objPath(bucket, key)
			if err != nil {
				writeS3Error(w, 400, "InvalidKey", err.Error())
				return
			}
			_ = os.MkdirAll(filepath.Dir(abs), 0o755)
			pdir := filepath.Join(s.mpDir, uid)
			entries, err := os.ReadDir(pdir)
			if err != nil {
				writeS3Error(w, 404, "NoSuchUpload", err.Error())
				return
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
			tmp := abs + ".s3tmp." + randID()
			out, err := os.Create(tmp)
			if err != nil {
				writeS3Error(w, 500, "InternalError", err.Error())
				return
			}
			h := md5.New()
			for _, e := range entries {
				pf, perr := os.Open(filepath.Join(pdir, e.Name()))
				if perr != nil {
					_ = out.Close()
					_ = os.Remove(tmp)
					writeS3Error(w, 500, "InternalError", perr.Error())
					return
				}
				_, _ = io.Copy(io.MultiWriter(out, h), pf)
				_ = pf.Close()
			}
			_ = out.Close()
			_ = os.Rename(tmp, abs)
			_ = os.RemoveAll(pdir)
			etag := `"` + hex.EncodeToString(h.Sum(nil)) + `"`
			w.Header().Set("Content-Type", "application/xml")
			w.Header().Set("ETag", etag)
			fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>%s</Bucket><Key>%s</Key><ETag>%s</ETag></CompleteMultipartUploadResult>`,
				xmlEscape(bucket), xmlEscape(key), xmlEscape(etag))
			return
		case http.MethodDelete:
			_ = os.RemoveAll(filepath.Join(s.mpDir, uid))
			w.WriteHeader(204)
			return
		}
	}

	abs, err := s.objPath(bucket, key)
	if err != nil {
		writeS3Error(w, 400, "InvalidKey", err.Error())
		return
	}

	switch r.Method {
	case http.MethodPut:
		if copySrc := r.Header.Get("X-Amz-Copy-Source"); copySrc != "" {
			// Minimal CopyObject support
			dec, _ := url.PathUnescape(strings.TrimPrefix(copySrc, "/"))
			sp := strings.SplitN(dec, "/", 2)
			if len(sp) != 2 {
				writeS3Error(w, 400, "InvalidArgument", "bad copy source")
				return
			}
			srcAbs, err := s.objPath(sp[0], sp[1])
			if err != nil {
				writeS3Error(w, 404, "NoSuchKey", "not found")
				return
			}
			data, err := os.ReadFile(srcAbs)
			if err != nil {
				writeS3Error(w, 404, "NoSuchKey", "not found")
				return
			}
			_ = os.MkdirAll(filepath.Dir(abs), 0o755)
			_ = os.WriteFile(abs, data, 0o644)
			sum := md5.Sum(data)
			etag := `"` + hex.EncodeToString(sum[:]) + `"`
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>%s</ETag><LastModified>%s</LastModified></CopyObjectResult>`,
				xmlEscape(etag), time.Now().UTC().Format(time.RFC3339))
			return
		}
		_ = os.MkdirAll(filepath.Dir(abs), 0o755)
		tmp := abs + ".s3tmp." + randID()
		f, err := os.Create(tmp)
		if err != nil {
			writeS3Error(w, 500, "InternalError", err.Error())
			return
		}
		h := md5.New()
		_, cerr := io.Copy(io.MultiWriter(f, h), r.Body)
		_ = f.Close()
		if cerr != nil {
			_ = os.Remove(tmp)
			writeS3Error(w, 500, "InternalError", cerr.Error())
			return
		}
		if err := os.Rename(tmp, abs); err != nil {
			_ = os.Remove(tmp)
			writeS3Error(w, 500, "InternalError", err.Error())
			return
		}
		w.Header().Set("ETag", `"`+hex.EncodeToString(h.Sum(nil))+`"`)
		w.WriteHeader(200)
	case http.MethodGet, http.MethodHead:
		f, err := os.Open(abs)
		if err != nil {
			writeS3Error(w, 404, "NoSuchKey", "The specified key does not exist.")
			return
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil || fi.IsDir() {
			writeS3Error(w, 404, "NoSuchKey", "The specified key does not exist.")
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"%x-%x"`, fi.Size(), fi.ModTime().UnixNano()))
		http.ServeContent(w, r, fi.Name(), fi.ModTime(), f)
	case http.MethodDelete:
		_ = os.Remove(abs)
		w.WriteHeader(204)
	default:
		writeS3Error(w, 405, "MethodNotAllowed", "method not allowed")
	}
}

func (s *s3Server) handleBatchDelete(w http.ResponseWriter, r *http.Request, bucket string) {
	var req struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	_ = xml.NewDecoder(r.Body).Decode(&req)
	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	for _, obj := range req.Objects {
		if abs, err := s.objPath(bucket, obj.Key); err == nil {
			_ = os.Remove(abs)
		}
		fmt.Fprintf(&buf, `<Deleted><Key>%s</Key></Deleted>`, xmlEscape(obj.Key))
	}
	buf.WriteString(`</DeleteResult>`)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(200)
	_, _ = w.Write(buf.Bytes())
}

func (s *s3Server) handleListObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	bDir := s.bucketDir(bucket)
	_ = os.MkdirAll(bDir, 0o755)
	q := r.URL.Query()
	prefix := q.Get("prefix")
	delim := q.Get("delimiter")
	isV2 := q.Get("list-type") == "2"
	startAfter := q.Get("start-after")
	if marker := q.Get("marker"); marker != "" {
		startAfter = marker
	}
	if cont := q.Get("continuation-token"); cont != "" {
		startAfter = cont
	}
	maxKeys := 1000
	if mk, err := strconv.Atoi(q.Get("max-keys")); err == nil && mk > 0 && mk < 1000 {
		maxKeys = mk
	}

	type objInfo struct {
		key     string
		size    int64
		modTime time.Time
	}
	var all []objInfo
	_ = filepath.WalkDir(bDir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.Contains(d.Name(), ".s3tmp.") {
			return nil
		}
		rel, err := filepath.Rel(bDir, p)
		if err != nil {
			return nil
		}
		k := filepath.ToSlash(rel)
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		all = append(all, objInfo{key: k, size: fi.Size(), modTime: fi.ModTime().UTC()})
		return nil
	})
	sort.Slice(all, func(i, j int) bool { return all[i].key < all[j].key })

	var contents []objInfo
	cpSeen := make(map[string]bool)
	var commonPrefixes []string
	truncated := false
	nextToken := ""

	for _, o := range all {
		if delim != "" {
			rest := strings.TrimPrefix(o.key, prefix)
			if idx := strings.Index(rest, delim); idx >= 0 {
				cp := prefix + rest[:idx+len(delim)]
				if startAfter != "" && cp <= startAfter {
					continue
				}
				if !cpSeen[cp] {
					if len(contents)+len(commonPrefixes) >= maxKeys {
						truncated = true
						break
					}
					cpSeen[cp] = true
					commonPrefixes = append(commonPrefixes, cp)
					nextToken = cp
				}
				continue
			}
		}
		if startAfter != "" && o.key <= startAfter {
			continue
		}
		if len(contents)+len(commonPrefixes) >= maxKeys {
			truncated = true
			break
		}
		contents = append(contents, o)
		nextToken = o.key
	}

	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	fmt.Fprintf(&buf, `<Name>%s</Name><Prefix>%s</Prefix><MaxKeys>%d</MaxKeys><IsTruncated>%v</IsTruncated>`,
		xmlEscape(bucket), xmlEscape(prefix), maxKeys, truncated)
	if isV2 {
		fmt.Fprintf(&buf, `<KeyCount>%d</KeyCount>`, len(contents)+len(commonPrefixes))
		if truncated {
			fmt.Fprintf(&buf, `<NextContinuationToken>%s</NextContinuationToken>`, xmlEscape(nextToken))
		}
	} else if truncated {
		fmt.Fprintf(&buf, `<NextMarker>%s</NextMarker>`, xmlEscape(nextToken))
	}
	if delim != "" {
		fmt.Fprintf(&buf, `<Delimiter>%s</Delimiter>`, xmlEscape(delim))
	}
	for _, o := range contents {
		fmt.Fprintf(&buf, `<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>"%x-%x"</ETag><Size>%d</Size><StorageClass>STANDARD</StorageClass></Contents>`,
			xmlEscape(o.key), o.modTime.Format("2006-01-02T15:04:05.000Z"), o.size, o.modTime.UnixNano(), o.size)
	}
	for _, cp := range commonPrefixes {
		fmt.Fprintf(&buf, `<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>`, xmlEscape(cp))
	}
	buf.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(200)
	_, _ = w.Write(buf.Bytes())
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// =========================================================================
// Minimal Restic REST Server v2 (for restic backup + restic mount)
// =========================================================================

type resticServer struct {
	rootDir string
}

func newResticServer(rootDir string) *resticServer {
	_ = os.MkdirAll(rootDir, 0o700)
	return &resticServer{rootDir: rootDir}
}

func (rs *resticServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rel := strings.TrimPrefix(r.URL.Path, "/restic")
	rel = strings.TrimPrefix(rel, "/")

	// POST /restic/?create=true -> initialize repository layout
	if rel == "" {
		if r.Method == http.MethodPost {
			for _, sub := range []string{"data", "keys", "locks", "snapshots", "index"} {
				_ = os.MkdirAll(filepath.Join(rs.rootDir, sub), 0o755)
			}
			w.WriteHeader(200)
			return
		}
		w.WriteHeader(200)
		return
	}

	if rel == "config" {
		rs.handleBlob(w, r, filepath.Join(rs.rootDir, "config"))
		return
	}

	parts := strings.SplitN(rel, "/", 2)
	typ := parts[0]
	switch typ {
	case "data", "keys", "locks", "snapshots", "index":
	default:
		http.Error(w, "invalid type", 404)
		return
	}
	dir := filepath.Join(rs.rootDir, typ)
	_ = os.MkdirAll(dir, 0o755)

	name := ""
	if len(parts) == 2 {
		name = parts[1]
	}
	if name == "" {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", 405)
			return
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		if strings.Contains(r.Header.Get("Accept"), "rest.v2") {
			type item struct {
				Name string `json:"name"`
				Size int64  `json:"size"`
			}
			out := make([]item, 0, len(entries))
			for _, e := range entries {
				if e.IsDir() || strings.Contains(e.Name(), ".rtmp.") {
					continue
				}
				fi, err := e.Info()
				if err != nil {
					continue
				}
				out = append(out, item{Name: e.Name(), Size: fi.Size()})
			}
			w.Header().Set("Content-Type", "application/vnd.x.restic.rest.v2")
			_ = json.NewEncoder(w).Encode(out)
		} else {
			out := make([]string, 0, len(entries))
			for _, e := range entries {
				if !e.IsDir() && !strings.Contains(e.Name(), ".rtmp.") {
					out = append(out, e.Name())
				}
			}
			w.Header().Set("Content-Type", "application/vnd.x.restic.rest.v1")
			_ = json.NewEncoder(w).Encode(out)
		}
		return
	}

	if strings.Contains(name, "/") || strings.Contains(name, "..") {
		http.Error(w, "bad name", 400)
		return
	}
	rs.handleBlob(w, r, filepath.Join(dir, name))
}

func (rs *resticServer) handleBlob(w http.ResponseWriter, r *http.Request, abs string) {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		f, err := os.Open(abs)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil || fi.IsDir() {
			http.Error(w, "not found", 404)
			return
		}
		http.ServeContent(w, r, fi.Name(), fi.ModTime(), f)
	case http.MethodPost:
		tmp := abs + ".rtmp." + randID()
		f, err := os.Create(tmp)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_, cerr := io.Copy(f, r.Body)
		_ = f.Close()
		if cerr != nil {
			_ = os.Remove(tmp)
			http.Error(w, cerr.Error(), 500)
			return
		}
		if err := os.Rename(tmp, abs); err != nil {
			_ = os.Remove(tmp)
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(200)
	case http.MethodDelete:
		if err := os.Remove(abs); err != nil && !os.IsNotExist(err) {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(200)
	default:
		http.Error(w, "method not allowed", 405)
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:18765", "listen address")
	root := flag.String("root", "", "storage root directory")
	rtt := flag.Duration("rtt", 800*time.Millisecond, "simulated per-request network RTT")
	rps := flag.Float64("rps", 25, "simulated account API rate limit (req/s)")
	bwMbps := flag.Float64("bw-mbps", 100, "simulated shared bandwidth ceiling in Mbps (e.g. 100 = 12.5 MB/s)")
	flag.Parse()

	if *root == "" {
		dir, err := os.MkdirTemp("", "harshcloud-*")
		if err != nil {
			log.Fatal(err)
		}
		*root = dir
	}
	driveDir := filepath.Join(*root, "drive")
	davDir := filepath.Join(*root, "webdav")
	s3Dir := filepath.Join(*root, "s3")
	resticDir := filepath.Join(*root, "restic")
	_ = os.MkdirAll(driveDir, 0o700)
	_ = os.MkdirAll(davDir, 0o700)
	_ = os.MkdirAll(s3Dir, 0o700)
	_ = os.MkdirAll(resticDir, 0o700)

	sh := newShaper(*rtt, *rps, *bwMbps)
	ds := newDriveServer(driveDir)
	dav := &davServer{rootDir: davDir}
	s3 := newS3Server(s3Dir)
	rs := newResticServer(resticDir)

	mux := http.NewServeMux()
	mux.HandleFunc("/_stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(sh.statsJSON())
	})
	mux.HandleFunc("/_reset", func(w http.ResponseWriter, r *http.Request) {
		sh.reset()
		w.WriteHeader(204)
	})
	mux.HandleFunc("/upload/drive/v3/files", ds.handleUpload)
	mux.HandleFunc("/drive/v3/files", ds.handleFiles)
	mux.HandleFunc("/drive/v3/files/", ds.handleFiles)
	mux.Handle("/webdav", dav)
	mux.Handle("/webdav/", dav)
	mux.Handle("/restic", rs)
	mux.Handle("/restic/", rs)
	mux.Handle("/", s3)

	log.Printf("harshcloud listening on http://%s (rtt=%s rps=%.0f bw=%.0fMbps root=%s)", *addr, *rtt, *rps, *bwMbps, *root)
	srv := &http.Server{Addr: *addr, Handler: sh.wrap(mux)}
	log.Fatal(srv.ListenAndServe())
}
