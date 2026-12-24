package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

type Connection struct {
	Provider     string          `json:"provider"`
	Token        json.RawMessage `json:"token,omitempty"`
	ClientID     string          `json:"clientId,omitempty"`
	ClientSecret string          `json:"clientSecret,omitempty"`
	URL          string          `json:"url,omitempty"`
}
type Bucket struct {
	Connection string `json:"connection"`
	Path       string `json:"path"`
}
type Config struct {
	Connections map[string]Connection `json:"connections"`
	Buckets     map[string]Bucket     `json:"buckets"`
}

var idPattern = regexp.MustCompile("^[a-z][a-z0-9_]{0,40}$")
var bucketPattern = regexp.MustCompile("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")

func (c Config) public() Config {
	v := Config{Connections: map[string]Connection{}, Buckets: c.Buckets}
	for k, x := range c.Connections {
		x.Token = nil
		x.ClientSecret = ""
		v.Connections[k] = x
	}
	return v
}
func validPath(p string) bool {
	return p != "" && p != "." && p != ".." && !strings.HasPrefix(p, "../") && path.Clean(p) == p && !path.IsAbs(p) && strings.TrimSpace(p) == p && !strings.ContainsAny(p, ":\\\"'\r\n\t\x00")
}
func (c Config) validate(old Config) error {
	if c.Buckets == nil || c.Connections == nil {
		return errors.New("connections and buckets required")
	}
	for k, x := range c.Connections {
		if !idPattern.MatchString(k) {
			return errors.New("invalid connection name")
		}
		if strings.ContainsAny(x.ClientSecret+x.ClientID+x.URL, "\r\n\x00") {
			return errors.New("invalid field")
		}
		switch x.Provider {
		case "local":
			if os.Getenv("LOCAL_ROOT") == "" {
				return errors.New("local access disabled")
			}
		case "webdav":
			u, e := url.Parse(x.URL)
			if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") || !allowed(x.URL) {
				return errors.New("webdav URL must be allowlisted by operator")
			}
		case "drive", "yandex":
			if prev, ok := old.Connections[k]; ok && prev.Provider == x.Provider && prev.ClientID == x.ClientID {
				if len(x.Token) == 0 {
					x.Token = prev.Token
				}
				if x.ClientSecret == "" {
					x.ClientSecret = prev.ClientSecret
				}
			}
			var t struct {
				Access string `json:"access_token"`
			}
			if json.Unmarshal(x.Token, &t) != nil || t.Access == "" {
				return errors.New("OAuth token object required")
			}
			if x.Provider == "drive" && (x.ClientID == "" || x.ClientSecret == "") {
				return errors.New("Google OAuth client required")
			}
			c.Connections[k] = x
		default:
			return errors.New("unsupported provider")
		}
	}
	for k, b := range c.Buckets {
		if !bucketPattern.MatchString(k) || strings.Contains(k, "..") || net.ParseIP(k) != nil || !validPath(b.Path) {
			return errors.New("invalid bucket or relative path")
		}
		x, ok := c.Connections[b.Connection]
		if !ok {
			return errors.New("unknown connection")
		}
		for n, a := range c.Buckets {
			if n != k && (a.Connection == b.Connection || x.Provider == "local" && c.Connections[a.Connection].Provider == "local") && strings.HasPrefix(strings.ToLower(a.Path)+"/", strings.ToLower(b.Path)+"/") {
				return errors.New("overlapping bucket paths")
			}
		}
	}
	return nil
}
func allowed(raw string) bool {
	for _, v := range strings.Split(os.Getenv("WEBDAV_URLS"), ",") {
		if raw == v {
			return true
		}
	}
	return false
}
func readConfig(r io.Reader) (Config, error) {
	var c Config
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, errors.New("invalid JSON configuration")
	}
	if d.Decode(new(any)) != io.EOF {
		return c, errors.New("trailing data")
	}
	return c, nil
}
func atomicFile(name string, b []byte) error {
	f, e := os.CreateTemp(filepath.Dir(name), ".write-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(b); e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e != nil {
		return e
	}
	if ce != nil {
		return ce
	}
	return os.Rename(f.Name(), name)
}
func sortedKeys[T any](m map[string]T) []string {
	a := make([]string, 0, len(m))
	for k := range m {
		a = append(a, k)
	}
	sort.Strings(a)
	return a
}

// Keep refreshed OAuth tokens across restarts. A new credential set has a new
// fingerprint. Bucket changes alone never recreate the provider file.
func (c Config) providers(dir string) (string, error) {
	js, _ := json.Marshal(c.Connections)
	name := filepath.Join(dir, fmt.Sprintf("providers-%x.conf", sha256.Sum256(js)))
	if _, e := os.Stat(name); e == nil {
		return name, nil
	}
	var buf bytes.Buffer
	for _, k := range sortedKeys(c.Connections) {
		x := c.Connections[k]
		fmt.Fprintf(&buf, "[d_%s]\ntype = %s\n", k, x.Provider)
		switch x.Provider {
		case "webdav":
			fmt.Fprintf(&buf, "url = %s\nvendor = other\n", x.URL)
		case "drive", "yandex":
			t, _ := json.Marshal(x.Token)
			fmt.Fprintf(&buf, "token = %s\n", t)
			if x.ClientID != "" {
				fmt.Fprintf(&buf, "client_id = %s\nclient_secret = %s\n", x.ClientID, x.ClientSecret)
			}
		}
		buf.WriteString("\n")
	}
	return name, atomicFile(name, buf.Bytes())
}
func (c Config) remote(b Bucket) string {
	p := b.Path
	if c.Connections[b.Connection].Provider == "local" {
		p = filepath.Join(os.Getenv("LOCAL_ROOT"), p)
	}
	return "d_" + b.Connection + ":" + p
}
func (c Config) upstreams(live map[string]bool) string {
	var pairs []string
	for _, k := range sortedKeys(c.Buckets) {
		if live[k] {
			pairs = append(pairs, `"`+k+"="+c.remote(c.Buckets[k])+`"`)
		}
	}
	return strings.Join(pairs, " ")
}
