package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfiguration(t *testing.T) {
	for _, bad := range []string{"../src", "absolute/../name", "/etc", "x:dir", ".", "./files", "a\nb", "space/", "a//b", "a\\b", "a\"b"} {
		if validPath(bad) {
			t.Errorf("accepted %q", bad)
		}
	}
	t.Setenv("LOCAL_ROOT", "/files")
	c := Config{map[string]Connection{"disk": {Provider: "local"}}, map[string]Bucket{"photos": {"disk", "images"}, "other": {"disk", "images/old"}}}
	if c.validate(Config{}) == nil {
		t.Fatal("overlap")
	}
	c.Buckets["other"] = Bucket{"disk", "Other Files"}
	if e := c.validate(Config{}); e != nil {
		t.Fatal(e)
	}
	if s := c.upstreams(map[string]bool{"other": true}); s != `"other=d_disk:/files/Other Files"` {
		t.Fatal(s)
	}
}
func TestManagementRoundtrip(t *testing.T) {
	g := &Gateway{dir: t.TempDir(), admin: "test-only", refresh: make(chan struct{}, 1)}
	api := g.management()
	ask := func(method, body, token string, want int) string {
		req := httptest.NewRequest(method, "/v1/config", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rr := httptest.NewRecorder()
		api.ServeHTTP(rr, req)
		if rr.Code != want {
			t.Fatalf("%s %d", method, rr.Code)
		}
		return rr.Body.String()
	}
	ask("GET", "", "invalid", 401)
	data := `{"connections":{"disk":{"provider":"drive","clientId":"user","token":{"access_token":"sensitive"},"clientSecret":"private"}},"buckets":{"files":{"connection":"disk","path":"My Files"}}}`
	ask("PUT", data, g.admin, 202)
	v := ask("GET", "", g.admin, 200)
	if strings.Contains(v, "private") || strings.Contains(v, "sensitive") {
		t.Fatal("public API exposed secret")
	}
	ask("PUT", v, g.admin, 202)
	if g.desired.Connections["disk"].ClientSecret != "private" {
		t.Fatal("lost secret")
	}
	ask("PUT", strings.Replace(v, "My Files", "../unsafe", 1), g.admin, 400)
	if g.revision != 2 {
		t.Fatal("invalid update applied")
	}
	p, e := g.desired.providers(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	if info, _ := os.Stat(p); info.Mode().Perm() != 0600 {
		t.Fatal("unsafe permissions")
	}
	if err := os.WriteFile(p, []byte("refreshed"), 0600); err != nil {
		t.Fatal(err)
	}
	_, _ = g.desired.providers(g.dir)
	b, _ := os.ReadFile(p)
	if string(b) != "refreshed" {
		t.Fatal("overwrote refreshed token")
	}
}
func TestConfigCannotInject(t *testing.T) {
	c := Config{map[string]Connection{"d": {Provider: "yandex", Token: json.RawMessage(`{"access_token":"ok"}`), ClientID: "x\n[any]"}}, map[string]Bucket{}}
	if c.validate(Config{}) == nil {
		t.Error("allowed newline")
	}
	if _, e := readConfig(strings.NewReader(`{"connections":{},"buckets":{},"args":"oops"}`)); e == nil {
		t.Error("allowed unknown fields")
	}
	if safeRoots("/", "/tmp") {
		t.Error("unsafe root")
	}
	d := t.TempDir()
	if safeRoots(d, filepath.Join(d, "absent")) {
		t.Error("allowed missing data path")
	}
}
func TestPendingRoutingAndOutage(t *testing.T) {
	config := Config{map[string]Connection{"disk": {Provider: "local"}}, map[string]Bucket{"photos": {"disk", "data"}}}
	g := &Gateway{serving: config, desired: config, revision: 2, applied: 1, live: map[string]bool{"photos": true}}
	if !g.routable("photos") {
		t.Error("unaffected route blocked")
	}
	g.desired = Config{config.Connections, map[string]Bucket{"photos": {"disk", "new"}}}
	if g.routable("photos") {
		t.Error("stale route allowed")
	}
	r := httptest.NewRecorder()
	g.ServeHTTP(r, httptest.NewRequest("GET", "/photos/one", nil))
	if r.Code != 503 || !strings.Contains(r.Body.String(), "ServiceUnavailable") {
		t.Error("wrong offline response")
	}
}
func TestReapUploads(t *testing.T) {
	w := worker{uploads: map[string]time.Time{"expired": time.Now().Add(-30 * time.Hour), "active": time.Now()}}
	w.expire()
	if len(w.uploads) != 1 || w.uploads["active"].IsZero() {
		t.Fatal("upload TTL")
	}
}
func TestChildEnvironment(t *testing.T) {
	t.Setenv("ADMIN_TOKEN", "sentinel")
	t.Setenv("RCLONE_CONFIG_JOINED_TYPE", "unsafe")
	if strings.Contains(strings.Join(rclone(context.Background(), "test").Env, " "), "sentinel") || strings.Contains(strings.Join(rclone(context.Background(), "test").Env, " "), "unsafe") {
		t.Fatal("leaked environment")
	}
}
func TestBucketManagement(t *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		r := httptest.NewRecorder()
		new(Gateway).ServeHTTP(r, httptest.NewRequest(method, "/photos", nil))
		if r.Code != 405 {
			t.Fatal(r.Code)
		}
	}
}
