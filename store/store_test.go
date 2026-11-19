package store

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

type cluster struct {
	t     *testing.T
	ids   []string
	nodes map[string]*Node
	srvs  map[string]*http.Server
	addrs map[string]string
}

func newCluster(t *testing.T, hints bool) *cluster {
	t.Helper()
	c := &cluster{t: t, ids: []string{"n1", "n2", "n3"}, nodes: map[string]*Node{}, srvs: map[string]*http.Server{}, addrs: map[string]string{}}
	lns := map[string]net.Listener{}
	peers := map[string]string{}
	for _, id := range c.ids {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[id] = ln
		c.addrs[id] = ln.Addr().String()
		peers[id] = "http://" + c.addrs[id]
	}
	for _, id := range c.ids {
		c.nodes[id] = NewNode(Config{ID: id, Peers: peers, Timeout: 500 * time.Millisecond, HintsEnabled: hints, HintInterval: 50 * time.Millisecond})
		c.serve(id, lns[id])
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.nodes[id].Close()
			c.srvs[id].Close()
		}
	})
	return c
}

func (c *cluster) serve(id string, ln net.Listener) {
	srv := &http.Server{Handler: c.nodes[id].Handler()}
	c.srvs[id] = srv
	go srv.Serve(ln)
}

func (c *cluster) stop(id string) { c.srvs[id].Close() }

func (c *cluster) start(id string) {
	ln, err := net.Listen("tcp", c.addrs[id])
	if err != nil {
		c.t.Fatal(err)
	}
	c.serve(id, ln)
}

func (c *cluster) do(id, method, path, body string) (int, map[string]any) {
	req, _ := http.NewRequest(method, "http://"+c.addrs[id]+path, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]any
	json.Unmarshal(b, &m)
	return resp.StatusCode, m
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if f() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", what)
}

func TestRingBalanceAndDistinctReplicas(t *testing.T) {
	r := NewRing([]string{"a", "b", "c"}, 128)
	owners := map[string]int{}
	for i := 0; i < 9000; i++ {
		reps := r.Replicas(fmt.Sprintf("key-%d", i), 3)
		if len(reps) != 3 || reps[0] == reps[1] || reps[1] == reps[2] || reps[0] == reps[2] {
			t.Fatalf("replicas not distinct: %v", reps)
		}
		owners[reps[0]]++
	}
	for n, c := range owners {
		if c < 2400 || c > 3600 { // 3000 +/- 20%
			t.Fatalf("node %s owns %d of 9000 keys as primary", n, c)
		}
	}
}

func TestRingAddNodeMovesAboutOneQuarter(t *testing.T) {
	before := NewRing([]string{"a", "b", "c"}, 128)
	after := NewRing([]string{"a", "b", "c", "d"}, 128)
	moved := 0
	for i := 0; i < 8000; i++ {
		k := fmt.Sprintf("key-%d", i)
		if before.Replicas(k, 1)[0] != after.Replicas(k, 1)[0] {
			moved++
		}
	}
	if moved < 1200 || moved > 2800 { // ideal is 2000 (1/4)
		t.Fatalf("moved %d of 8000", moved)
	}
}

func TestAllUpQuorumWriteAndRead(t *testing.T) {
	c := newCluster(t, false)
	code, m := c.do("n1", "PUT", "/kv/a", "hello")
	if code != 200 || m["acks"].(float64) < 2 {
		t.Fatalf("put: %d %v", code, m)
	}
	code, m = c.do("n2", "GET", "/kv/a", "")
	if code != 200 || m["value"] != "hello" {
		t.Fatalf("get: %d %v", code, m)
	}
}

func TestOneNodeDownQuorumWorksAllFails(t *testing.T) {
	c := newCluster(t, false)
	c.stop("n3")
	if code, m := c.do("n1", "PUT", "/kv/a?w=quorum", "v"); code != 200 {
		t.Fatalf("quorum put: %d %v", code, m)
	}
	if code, m := c.do("n1", "GET", "/kv/a?r=quorum", ""); code != 200 || m["value"] != "v" {
		t.Fatalf("quorum get: %d %v", code, m)
	}
	code, m := c.do("n1", "PUT", "/kv/a?w=all", "v2")
	if code != 503 || m["acks"].(float64) != 2 {
		t.Fatalf("all put should fail with 2 acks: %d %v", code, m)
	}
}

func TestTwoNodesDownQuorumFailsOneWorks(t *testing.T) {
	c := newCluster(t, false)
	c.stop("n2")
	c.stop("n3")
	if code, _ := c.do("n1", "PUT", "/kv/a?w=quorum", "v"); code != 503 {
		t.Fatalf("quorum put should be 503, got %d", code)
	}
	if code, _ := c.do("n1", "PUT", "/kv/b?w=one", "v"); code != 200 {
		t.Fatalf("one put should be 200, got %d", code)
	}
}

func TestHintedHandoffDeliversAfterRestart(t *testing.T) {
	c := newCluster(t, true)
	c.stop("n3")
	if code, _ := c.do("n1", "PUT", "/kv/a?w=quorum", "v"); code != 200 {
		t.Fatal("quorum put failed")
	}
	eventually(t, "hint recorded", func() bool { return c.nodes["n1"].HintCount() > 0 })
	if _, ok := c.nodes["n3"].Local("a"); ok {
		t.Fatal("n3 should not have the key while down")
	}
	c.start("n3")
	eventually(t, "n3 receives hinted write", func() bool { v, ok := c.nodes["n3"].Local("a"); return ok && v.Value == "v" })
	eventually(t, "hint cleared", func() bool { return c.nodes["n1"].HintCount() == 0 })
}

func TestReadRepairFixesStaleReplica(t *testing.T) {
	c := newCluster(t, false) // hints off so read repair is the only path
	c.stop("n3")
	c.do("n1", "PUT", "/kv/a?w=quorum", "v")
	c.start("n3")
	if _, ok := c.nodes["n3"].Local("a"); ok {
		t.Fatal("n3 should be stale")
	}
	code, m := c.do("n1", "GET", "/kv/a?r=all", "")
	if code != 200 || m["repaired"].(float64) != 1 {
		t.Fatalf("expected one repair: %d %v", code, m)
	}
	if v, ok := c.nodes["n3"].Local("a"); !ok || v.Value != "v" {
		t.Fatal("n3 not repaired")
	}
}

func TestLastWriteWins(t *testing.T) {
	c := newCluster(t, false)
	c.do("n1", "PUT", "/kv/a", "old")
	c.do("n2", "PUT", "/kv/a", "new")
	_, m := c.do("n3", "GET", "/kv/a?r=all", "")
	if m["value"] != "new" {
		t.Fatalf("got %v", m)
	}
	n := c.nodes["n1"]
	n.apply("a", Version{Value: "stale", TS: 1}) // older timestamp must be ignored
	if v, _ := n.Local("a"); v.Value != "new" {
		t.Fatalf("stale write applied: %v", v)
	}
}

func TestAPIErrors(t *testing.T) {
	c := newCluster(t, false)
	if code, _ := c.do("n1", "GET", "/kv/missing", ""); code != 404 {
		t.Fatalf("missing key: %d", code)
	}
	if code, _ := c.do("n1", "PUT", "/kv/a?w=banana", "x"); code != 400 {
		t.Fatalf("bad level: %d", code)
	}
	if code, _ := c.do("n1", "PUT", "/kv/a?w=4", "x"); code != 400 {
		t.Fatalf("level above rf: %d", code)
	}
	if code, _ := c.do("n1", "POST", "/kv/a", "x"); code != 405 {
		t.Fatalf("post: %d", code)
	}
	if code, _ := c.do("n1", "GET", "/ring", ""); code != 400 {
		t.Fatalf("ring without key: %d", code)
	}
}
