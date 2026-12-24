package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"
)

type worker struct {
	cmd     *exec.Cmd
	address string
	done    chan struct{}
	key     string
	busy    int
	uploads map[string]time.Time
}

func (w *worker) alive() bool {
	if w == nil {
		return false
	}
	select {
	case <-w.done:
		return false
	default:
		return true
	}
}
func (w *worker) stop() {
	if w.alive() {
		_ = w.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-w.done:
		case <-time.After(4 * time.Second):
			_ = w.cmd.Process.Kill()
		}
	}
}

type Gateway struct {
	mu                         sync.Mutex
	dir, admin, access, secret string
	desired, serving           Config
	current                    *worker
	revision, applied          int
	live                       map[string]bool
	retired                    []*worker
	refresh                    chan struct{}
}

func rclone(ctx context.Context, file string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "rclone", append([]string{"--config", file, "--retries", "1", "--low-level-retries", "1", "--contimeout", "6s", "--timeout", "60s", "--log-level", "ERROR"}, args...)...)
	// Do not leak management credentials or inherit unrelated backend options.
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + filepath.Dir(file)}
	for _, k := range []string{"SSL_CERT_FILE", "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "no_proxy"} {
		if v, ok := os.LookupEnv(k); ok {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
	}
	return cmd
}
func (g *Gateway) start(ctx context.Context, file, upstreams string) (*worker, error) {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		return nil, e
	}
	addr := l.Addr().String()
	l.Close()
	cmd := rclone(ctx, file, "serve", "s3", "joined:", "--addr", addr, "--vfs-cache-mode", "off", "--dir-cache-time", "2s", "--force-path-style", "--no-traverse")
	var auth bytes.Buffer
	w := csv.NewWriter(&auth)
	_ = w.Write([]string{g.access + "," + g.secret})
	w.Flush()
	cmd.Env = append(cmd.Env, "RCLONE_CONFIG_JOINED_TYPE=combine", "RCLONE_CONFIG_JOINED_UPSTREAMS="+upstreams, "RCLONE_AUTH_KEY="+strings.TrimSpace(auth.String()))
	if e = cmd.Start(); e != nil {
		return nil, e
	}
	p := &worker{cmd: cmd, address: addr, done: make(chan struct{}), key: file + "\n" + upstreams, uploads: map[string]time.Time{}}
	go func() { _ = cmd.Wait(); close(p.done) }()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-p.done:
			return nil, errors.New("rclone startup failed")
		case <-time.After(50 * time.Millisecond):
		}
		c, err := net.DialTimeout("tcp", addr, 150*time.Millisecond)
		if err == nil {
			c.Close()
			return p, nil
		}
	}
	p.stop()
	return nil, errors.New("rclone startup timed out")
}
func probe(ctx context.Context, file string, c Config) map[string]bool {
	var wg sync.WaitGroup
	var mu sync.Mutex
	live := map[string]bool{}
	sem := make(chan struct{}, 3)
	for k, b := range c.Buckets {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			child, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			ok := true
			if c.Connections[b.Connection].Provider == "local" {
				root, err := os.OpenRoot(os.Getenv("LOCAL_ROOT"))
				ok = err == nil
				if ok {
					st, e := root.Stat(b.Path)
					ok = e == nil && st.IsDir()
					root.Close()
				}
			}
			if ok {
				out, err := rclone(child, file, "lsjson", c.remote(b), "--stat", "--no-modtime", "--no-mimetype").Output()
				var entry struct{ IsDir bool }
				ok = err == nil && json.Unmarshal(out, &entry) == nil && entry.IsDir
			}
			mu.Lock()
			live[k] = ok
			mu.Unlock()
		})
	}
	wg.Wait()
	return live
}

// Construct the replacement before routing any new requests to it. Only one
// reconciler can launch workers, so probes and configuration updates never race.
func (g *Gateway) reconcile(ctx context.Context) {
	g.mu.Lock()
	c, rev, old := g.desired, g.revision, g.current
	g.mu.Unlock()
	file, e := c.providers(g.dir)
	if e != nil {
		log.Print("cannot prepare provider file")
		return
	}
	live := probe(ctx, file, c)
	upstreams := c.upstreams(live)
	var next *worker
	if upstreams != "" {
		if old.alive() && old.key == file+"\n"+upstreams {
			next = old
		} else {
			next, e = g.start(ctx, file, upstreams)
			if e != nil {
				// A provider can pass the probe and still fail during combine initialization.
				// Retry incrementally, keeping the last usable subset.
				log.Print("combined worker unavailable; isolating connections")
				subset := map[string]bool{}
				for _, k := range sortedKeys(live) {
					if !live[k] || ctx.Err() != nil {
						continue
					}
					subset[k] = true
					attempt, err := g.start(ctx, file, c.upstreams(subset))
					if err != nil {
						subset[k] = false
						continue
					}
					if next != nil {
						next.stop()
					}
					next = attempt
				}
				for k := range live {
					live[k] = subset[k]
				}
			}
		}
	}
	g.mu.Lock()
	if g.revision != rev {
		g.mu.Unlock()
		if next != nil && next != old {
			next.stop()
		}
		return
	}
	if old != next && old != nil {
		g.retired = append(g.retired, old)
	}
	g.serving = c
	g.current = next
	g.live = live
	g.applied = rev
	g.mu.Unlock()
}
func (g *Gateway) sweep() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.current != nil && !g.current.alive() {
		g.signal()
	}
	if g.current != nil {
		g.current.expire()
	}
	kept := g.retired[:0]
	for _, p := range g.retired {
		p.expire()
		if p.busy == 0 && len(p.uploads) == 0 {
			go p.stop()
		} else {
			kept = append(kept, p)
		}
	}
	g.retired = kept
}
func (w *worker) expire() {
	for k, t := range w.uploads {
		if time.Since(t) > 24*time.Hour {
			delete(w.uploads, k)
		}
	}
}
func (g *Gateway) signal() {
	select {
	case g.refresh <- struct{}{}:
	default:
	}
}
func (g *Gateway) run(ctx context.Context, interval time.Duration) {
	timer := time.NewTicker(interval)
	defer timer.Stop()
	reap := time.NewTicker(time.Second)
	defer reap.Stop()
	g.signal()
	for {
		select {
		case <-ctx.Done():
			return
		case <-reap.C:
			g.sweep()
			continue
		case <-timer.C:
		case <-g.refresh:
		}
		g.reconcile(ctx)
		g.sweep()
	}
}
func unavailable(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Retry-After", "5")
	w.WriteHeader(503)
	io.WriteString(w, "<Error><Code>ServiceUnavailable</Code><Message>Storage temporarily unavailable</Message></Error>")
}

// Only requests to changed mappings wait for a new generation.
func (g *Gateway) routable(bucket string) bool {
	if bucket == "" {
		return g.applied == g.revision
	}
	b, was := g.serving.Buckets[bucket]
	desired, want := g.desired.Buckets[bucket]
	if !was && !want {
		return true
	}
	return was && want && g.live[bucket] && b == desired && (g.applied == g.revision || reflect.DeepEqual(g.serving.Connections[b.Connection], g.desired.Connections[b.Connection]))
}
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if bucket != "" && key == "" && (r.Method == "PUT" || r.Method == "DELETE") {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusMethodNotAllowed)
		io.WriteString(w, "<Error><Code>MethodNotAllowed</Code><Message>Manage buckets through the admin API</Message></Error>")
		return
	}
	q := r.URL.Query()
	upload := q.Get("uploadId")
	g.mu.Lock()
	p := g.current
	ok := g.routable(bucket)
	if upload != "" {
		if p != nil {
			if _, held := p.uploads[upload]; held {
				ok = true
			}
		}
		for _, prev := range g.retired {
			if _, held := prev.uploads[upload]; held {
				p = prev
				ok = true
				break
			}
		}
	}
	if !ok || !p.alive() {
		g.mu.Unlock()
		unavailable(w)
		return
	}
	p.busy++
	if _, known := p.uploads[upload]; known {
		p.uploads[upload] = time.Now()
	}
	g.mu.Unlock()
	defer func() { g.mu.Lock(); p.busy--; g.mu.Unlock() }()
	proxy := httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			// Preserve the signed Host, escaped path and query verbatim for SigV4.
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = p.address
			pr.Out.Host = pr.In.Host
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { unavailable(w) },
		ModifyResponse: func(res *http.Response) error {
			if res.StatusCode >= 500 || (res.StatusCode == 404 && r.Method == "HEAD" && key == "") {
				g.signal()
			}
			if res.StatusCode < 200 || res.StatusCode >= 300 {
				return nil
			}
			if r.Method == "POST" && q.Has("uploads") {
				raw, e := io.ReadAll(io.LimitReader(res.Body, 65536))
				res.Body.Close()
				if e != nil {
					return e
				}
				res.Body = io.NopCloser(bytes.NewReader(raw))
				var result struct {
					ID string `xml:"UploadId"`
				}
				if xml.Unmarshal(raw, &result) != nil || result.ID == "" {
					return fmt.Errorf("invalid multipart response")
				}
				g.mu.Lock()
				p.uploads[result.ID] = time.Now()
				g.mu.Unlock()
			} else if upload != "" && (r.Method == "POST" || r.Method == "DELETE") {
				g.mu.Lock()
				delete(p.uploads, upload)
				g.mu.Unlock()
			}
			return nil
		},
	}
	proxy.ServeHTTP(w, r)
}
