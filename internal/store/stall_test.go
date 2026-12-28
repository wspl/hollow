package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// A connection that carries nothing any more must not keep anybody waiting.
func TestStalledDownloadIsTriedAgain(t *testing.T) {
	want := bytes.Repeat([]byte("hollow"), 100_000)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Content-Length", "600000")
			_, _ = w.Write(want[:1000])
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		_, _ = w.Write(want)
	}))
	defer srv.Close()
	g := newTestGDrive(t, newFakeDriveServer(t), false)
	g.filesAPI, g.readStall = srv.URL, 100*time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	got, err := g.GetRange(ctx, "x", 0, int64(len(want)))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("got %d bytes, %v", len(got), err)
	}
	if n := requests.Load(); n != 2 {
		t.Fatalf("%d requests", n)
	}
}

func TestStalledUploadEnds(t *testing.T) {
	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-stop }))
	defer srv.Close()
	defer close(stop)
	req, err := http.NewRequest(http.MethodPut, srv.URL, bytes.NewReader(make([]byte, 64<<20)))
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() {
		_, err := doWatched(http.DefaultClient, req, 200*time.Millisecond, time.Minute)
		ended <- err
	}()
	select {
	case err := <-ended:
		if !errors.Is(err, errStalled) {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("still waiting")
	}
}

// What is slow but moves takes longer than both limits.
func TestSlowTransferIsNotStalled(t *testing.T) {
	const limit = 400 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n, err := io.Copy(io.Discard, r.Body); n != 20 || err != nil {
			t.Errorf("received %d bytes, %v", n, err)
		}
		for range 20 {
			_, _ = w.Write([]byte("x"))
			w.(http.Flusher).Flush()
			time.Sleep(limit / 10)
		}
	}))
	defer srv.Close()
	req, err := http.NewRequest(http.MethodPut, srv.URL, &slowReader{left: 20, pause: limit / 10})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := doWatched(http.DefaultClient, req, limit, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if b, err := io.ReadAll(resp.Body); len(b) != 20 || err != nil {
		t.Fatalf("got %d bytes, %v", len(b), err)
	}
}

type slowReader struct {
	left  int
	pause time.Duration
}

func (r *slowReader) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	time.Sleep(r.pause)
	r.left--
	p[0] = 'x'
	return 1, nil
}
