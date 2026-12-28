package store

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"
)

const (
	// Longer than Transport.ResponseHeaderTimeout, which begins when the request has been sent.
	sendStall = 2 * time.Minute
	readStall = 30 * time.Second
)

// errStalled ends a request over a connection that is still open but carries nothing any more, such as one
// that a proxy or a router has forgotten. Without it, whoever waits for the request would wait forever.
var errStalled = errors.New("the connection to Drive has stalled")

// doWatched makes a request, and gives up when nothing moves for a while, be it while connecting, sending,
// or reading the body of the answer. A slow transfer may take as long as it needs.
func doWatched(cli *http.Client, req *http.Request, send, read time.Duration) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(req.Context())
	sending := time.AfterFunc(send, func() { cancel(errStalled) })
	req = req.WithContext(ctx)
	watch := func(b io.ReadCloser) io.ReadCloser {
		return &sentBody{ReadCloser: b, timer: sending, limit: send}
	}
	if req.Body != nil && req.Body != http.NoBody {
		req.Body = watch(req.Body)
		if again := req.GetBody; again != nil {
			req.GetBody = func() (io.ReadCloser, error) {
				b, err := again()
				if err != nil {
					return nil, err
				}
				return watch(b), nil
			}
		}
	}
	resp, err := cli.Do(req)
	sending.Stop()
	if err != nil {
		if context.Cause(ctx) == errStalled {
			err = errStalled
		}
		cancel(nil)
		return nil, err
	}
	resp.Body = &watchedBody{ReadCloser: resp.Body, ctx: ctx, cancel: cancel, limit: read}
	return resp, nil
}

// sentBody is the body of a request. The transport asks for more whenever it has sent some.
type sentBody struct {
	io.ReadCloser
	timer *time.Timer
	limit time.Duration
}

func (b *sentBody) Read(p []byte) (int, error) {
	if b.timer.Stop() { // not after the answer has come
		b.timer.Reset(b.limit)
	}
	return b.ReadCloser.Read(p)
}

type watchedBody struct {
	io.ReadCloser
	ctx    context.Context
	cancel context.CancelCauseFunc
	limit  time.Duration
}

func (b *watchedBody) Read(p []byte) (int, error) {
	t := time.AfterFunc(b.limit, func() { b.cancel(errStalled) })
	n, err := b.ReadCloser.Read(p)
	t.Stop()
	if err != nil && err != io.EOF && context.Cause(b.ctx) == errStalled {
		err = errStalled
	}
	return n, err
}

func (b *watchedBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel(nil)
	return err
}
