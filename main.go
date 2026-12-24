package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
func reply(w http.ResponseWriter, n int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(n)
	_ = json.NewEncoder(w).Encode(v)
}
func (g *Gateway) management() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, "up") })
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		c := g.desired.public()
		g.mu.Unlock()
		reply(w, 200, c)
	})
	mux.HandleFunc("PUT /v1/config", func(w http.ResponseWriter, r *http.Request) {
		c, e := readConfig(http.MaxBytesReader(w, r.Body, 1<<20))
		if e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		if e = c.validate(g.desired); e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		js, _ := json.Marshal(c)
		if e = atomicFile(filepath.Join(g.dir, "config.json"), js); e != nil {
			http.Error(w, "cannot persist config", 500)
			return
		}
		g.desired = c
		g.revision++
		g.signal()
		reply(w, 202, map[string]int{"revision": g.revision})
	})
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		defer g.mu.Unlock()
		ready := g.current.alive()
		m := map[string]bool{}
		for k := range g.desired.Buckets {
			m[k] = ready && g.routable(k)
		}
		reply(w, 200, map[string]any{"revision": g.revision, "applied": g.applied, "serving": ready, "buckets": m})
	})
	mux.HandleFunc("POST /v1/recheck", func(w http.ResponseWriter, r *http.Request) { g.signal(); w.WriteHeader(202) })
	mux.HandleFunc("GET /v1/connections/{id}/usage", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		g.mu.Lock()
		c := g.desired
		g.mu.Unlock()
		x, ok := c.Connections[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		file, e := c.providers(g.dir)
		if e != nil {
			http.Error(w, "provider configuration unavailable", 500)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		root := "d_" + id + ":"
		if x.Provider == "local" {
			root += os.Getenv("LOCAL_ROOT")
		}
		b, e := rclone(ctx, file, "about", root, "--json").Output()
		if e != nil || !json.Valid(b) {
			http.Error(w, "quota unavailable or unsupported", 503)
			return
		}
		reply(w, 200, json.RawMessage(b))
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path != "/healthz" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+g.admin)) != 1 {
			http.Error(w, "unauthorized", 401)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
func main() {
	syscall.Umask(0077)
	g := &Gateway{dir: env("DATA_DIR", "/data"), admin: os.Getenv("ADMIN_TOKEN"), access: os.Getenv("S3_ACCESS_KEY"), secret: os.Getenv("S3_SECRET_KEY"), refresh: make(chan struct{}, 1), revision: 1}
	if len(g.admin) < 20 || len(g.access) < 3 || len(g.secret) < 16 || strings.ContainsAny(g.access+g.secret, ",\" \r\n") {
		log.Fatal("invalid ADMIN_TOKEN or S3 credentials")
	}
	if _, e := exec.LookPath("rclone"); e != nil {
		log.Fatal("rclone required")
	}
	if e := os.MkdirAll(g.dir, 0700); e != nil {
		log.Fatal(e)
	}
	if base := os.Getenv("LOCAL_ROOT"); base != "" && (!filepath.IsAbs(base) || !safeRoots(base, g.dir)) {
		log.Fatal("LOCAL_ROOT must be absolute and separate from DATA_DIR")
	}
	raw, e := os.ReadFile(filepath.Join(g.dir, "config.json"))
	if errors.Is(e, os.ErrNotExist) {
		raw = []byte(env("GATEWAY_CONFIG_JSON", `{"connections":{},"buckets":{}}`))
	} else if e != nil {
		log.Fatal(e)
	}
	c, e := readConfig(strings.NewReader(string(raw)))
	if e != nil {
		log.Fatal(e)
	}
	if e = c.validate(Config{}); e != nil {
		log.Fatal(e)
	}
	g.desired = c
	interval, e := time.ParseDuration(env("PROBE_INTERVAL", "1m"))
	if e != nil || interval < time.Second {
		log.Fatal("invalid PROBE_INTERVAL")
	}
	sig, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go g.run(ctx, interval)
	servers := []*http.Server{
		{Addr: env("ADMIN_ADDR", ":8080"), Handler: g.management(), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second},
		{Addr: env("S3_ADDR", ":9000"), Handler: g, ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 2 * time.Minute},
	}
	for _, srv := range servers {
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatal(err)
			}
		}()
	}
	<-sig.Done()
	drain, done := context.WithTimeout(context.Background(), 50*time.Second)
	defer done()
	for _, s := range servers {
		_ = s.Shutdown(drain)
	}
}
func safeRoots(a, b string) bool {
	a, e := filepath.EvalSymlinks(a)
	if e != nil {
		return false
	}
	b, e = filepath.EvalSymlinks(b)
	if e != nil {
		return false
	}
	a, _ = filepath.Abs(a)
	b, _ = filepath.Abs(b)
	return a != "/" && b != "/" && !strings.HasPrefix(a+"/", b+"/") && !strings.HasPrefix(b+"/", a+"/")
}
