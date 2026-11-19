package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Version is a value with a last-write-wins timestamp (unix nanoseconds, set by the coordinator).
type Version struct {
	Value string `json:"value"`
	TS    int64  `json:"ts"`
}

type Config struct {
	ID           string
	Peers        map[string]string // node id -> base URL, including this node
	RF           int               // replication factor
	VNodes       int
	Timeout      time.Duration // per-replica request timeout
	HintsEnabled bool
	HintInterval time.Duration
}

func (c *Config) defaults() {
	if c.RF == 0 {
		c.RF = 3
	}
	if c.VNodes == 0 {
		c.VNodes = 128
	}
	if c.Timeout == 0 {
		c.Timeout = time.Second
	}
	if c.HintInterval == 0 {
		c.HintInterval = 500 * time.Millisecond
	}
}

type Node struct {
	cfg    Config
	ring   *Ring
	client *http.Client

	mu   sync.RWMutex
	data map[string]Version

	hmu   sync.Mutex
	hints map[string]map[string]Version // target node -> key -> newest version it missed

	done chan struct{}
	once sync.Once
}

func NewNode(cfg Config) *Node {
	cfg.defaults()
	ids := make([]string, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	n := &Node{
		cfg:    cfg,
		ring:   NewRing(ids, cfg.VNodes),
		client: &http.Client{Timeout: cfg.Timeout},
		data:   map[string]Version{},
		hints:  map[string]map[string]Version{},
		done:   make(chan struct{}),
	}
	if cfg.HintsEnabled {
		go n.hintLoop()
	}
	return n
}

func (n *Node) Close() { n.once.Do(func() { close(n.done) }) }

// Local reads this node's own copy without involving other replicas.
func (n *Node) Local(key string) (Version, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	v, ok := n.data[key]
	return v, ok
}

// apply keeps the newer version; equal or older writes are ignored.
func (n *Node) apply(key string, v Version) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if cur, ok := n.data[key]; ok && cur.TS >= v.TS {
		return
	}
	n.data[key] = v
}

func (n *Node) HintCount() int {
	n.hmu.Lock()
	defer n.hmu.Unlock()
	c := 0
	for _, m := range n.hints {
		c += len(m)
	}
	return c
}

// ParseLevel turns one, quorum, all or a number into an ack count for rf replicas.
func ParseLevel(s string, rf int) (int, error) {
	switch strings.ToLower(s) {
	case "", "quorum":
		return rf/2 + 1, nil
	case "one":
		return 1, nil
	case "all":
		return rf, nil
	}
	k, err := strconv.Atoi(s)
	if err != nil || k < 1 || k > rf {
		return 0, fmt.Errorf("level must be one, quorum, all or 1..%d", rf)
	}
	return k, nil
}

func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"id": n.cfg.ID, "hints": n.HintCount()})
	})
	mux.HandleFunc("GET /ring", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if key == "" {
			writeJSON(w, 400, map[string]string{"error": "key is required"})
			return
		}
		writeJSON(w, 200, map[string]any{"key": key, "replicas": n.ring.Replicas(key, n.cfg.RF)})
	})
	mux.HandleFunc("PUT /kv/{key}", n.handlePut)
	mux.HandleFunc("GET /kv/{key}", n.handleGet)
	mux.HandleFunc("PUT /internal/kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		var v Version
		if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
			writeJSON(w, 400, map[string]string{"error": "bad body"})
			return
		}
		n.apply(r.PathValue("key"), v)
		w.WriteHeader(204)
	})
	mux.HandleFunc("GET /internal/kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, ok := n.Local(r.PathValue("key"))
		if !ok {
			writeJSON(w, 404, map[string]string{"error": "not found"})
			return
		}
		writeJSON(w, 200, v)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (n *Node) handlePut(w http.ResponseWriter, r *http.Request) {
	need, err := ParseLevel(r.URL.Query().Get("w"), n.cfg.RF)
	if err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, 400, map[string]string{"error": "bad body"})
		return
	}
	key := r.PathValue("key")
	v := Version{Value: string(body), TS: time.Now().UnixNano()}
	acks, total := n.write(key, v, need)
	resp := map[string]any{"key": key, "ts": v.TS, "acks": acks, "needed": need, "replicas": total}
	if acks < need {
		resp["error"] = "not enough replicas acknowledged"
		writeJSON(w, 503, resp)
		return
	}
	writeJSON(w, 200, resp)
}

// write sends v to every replica and returns as soon as need acks arrive.
// Replicas that fail get a hint, collected in the background.
func (n *Node) write(key string, v Version, need int) (acks, total int) {
	replicas := n.ring.Replicas(key, n.cfg.RF)
	total = len(replicas)
	type res struct {
		id  string
		err error
	}
	ch := make(chan res, total)
	for _, id := range replicas {
		go func(id string) { ch <- res{id, n.sendPut(id, key, v)} }(id)
	}
	got := 0
	collect := func() {
		r := <-ch
		got++
		if r.err == nil {
			acks++
		} else if n.cfg.HintsEnabled {
			n.addHint(r.id, key, v)
		}
	}
	for got < total && acks < need {
		collect()
	}
	if got < total { // keep draining so late failures still produce hints
		go func(remaining int) {
			for i := 0; i < remaining; i++ {
				r := <-ch
				if r.err != nil && n.cfg.HintsEnabled {
					n.addHint(r.id, key, v)
				}
			}
		}(total - got)
	}
	return acks, total
}

func (n *Node) sendPut(id, key string, v Version) error {
	if id == n.cfg.ID {
		n.apply(key, v)
		return nil
	}
	b, _ := json.Marshal(v)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPut, n.cfg.Peers[id]+"/internal/kv/"+key, bytes.NewReader(b))
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != 204 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

type readRes struct {
	id    string
	v     Version
	found bool
	err   error
}

func (n *Node) fetch(id, key string) readRes {
	if id == n.cfg.ID {
		v, ok := n.Local(key)
		return readRes{id: id, v: v, found: ok}
	}
	resp, err := n.client.Get(n.cfg.Peers[id] + "/internal/kv/" + key)
	if err != nil {
		return readRes{id: id, err: err}
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case 200:
		var v Version
		if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
			return readRes{id: id, err: err}
		}
		return readRes{id: id, v: v, found: true}
	case 404:
		return readRes{id: id}
	}
	return readRes{id: id, err: fmt.Errorf("status %d", resp.StatusCode)}
}

func (n *Node) handleGet(w http.ResponseWriter, r *http.Request) {
	need, err := ParseLevel(r.URL.Query().Get("r"), n.cfg.RF)
	if err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	key := r.PathValue("key")
	replicas := n.ring.Replicas(key, n.cfg.RF)
	ch := make(chan readRes, len(replicas))
	for _, id := range replicas {
		go func(id string) { ch <- n.fetch(id, key) }(id)
	}
	var answered []readRes
	for i := 0; i < len(replicas) && len(answered) < need; i++ {
		if rr := <-ch; rr.err == nil {
			answered = append(answered, rr)
		}
	}
	if len(answered) < need {
		writeJSON(w, 503, map[string]any{"key": key, "error": "not enough replicas answered", "answered": len(answered), "needed": need})
		return
	}
	var best Version
	found := false
	for _, a := range answered {
		if a.found && (!found || a.v.TS > best.TS) {
			best, found = a.v, true
		}
	}
	if !found {
		writeJSON(w, 404, map[string]any{"key": key, "error": "not found"})
		return
	}
	repaired := 0 // read repair: push the newest version to responders that were behind
	for _, a := range answered {
		if !a.found || a.v.TS < best.TS {
			if n.sendPut(a.id, key, best) == nil {
				repaired++
			}
		}
	}
	writeJSON(w, 200, map[string]any{"key": key, "value": best.Value, "ts": best.TS, "answered": len(answered), "repaired": repaired})
}

func (n *Node) addHint(target, key string, v Version) {
	n.hmu.Lock()
	defer n.hmu.Unlock()
	m := n.hints[target]
	if m == nil {
		m = map[string]Version{}
		n.hints[target] = m
	}
	if cur, ok := m[key]; !ok || cur.TS < v.TS {
		m[key] = v
	}
}

func (n *Node) hintLoop() {
	t := time.NewTicker(n.cfg.HintInterval)
	defer t.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-t.C:
			n.deliverHints()
		}
	}
}

func (n *Node) deliverHints() {
	n.hmu.Lock()
	type item struct {
		target, key string
		v           Version
	}
	var items []item
	for t, m := range n.hints {
		for k, v := range m {
			items = append(items, item{t, k, v})
		}
	}
	n.hmu.Unlock()
	for _, it := range items {
		if n.sendPut(it.target, it.key, it.v) != nil {
			continue
		}
		n.hmu.Lock()
		if cur, ok := n.hints[it.target][it.key]; ok && cur.TS == it.v.TS {
			delete(n.hints[it.target], it.key)
		}
		n.hmu.Unlock()
	}
}
