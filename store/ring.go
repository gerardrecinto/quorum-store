package store

import (
	"crypto/sha1"
	"encoding/binary"
	"sort"
	"strconv"
)

type point struct {
	hash uint32
	node string
}

// Ring is a consistent-hash ring with virtual nodes.
type Ring struct {
	points []point
	nodes  int
}

func hash(s string) uint32 {
	sum := sha1.Sum([]byte(s))
	return binary.BigEndian.Uint32(sum[:4])
}

func NewRing(nodes []string, vnodes int) *Ring {
	r := &Ring{nodes: len(nodes)}
	for _, n := range nodes {
		for i := 0; i < vnodes; i++ {
			r.points = append(r.points, point{hash(n + "#" + strconv.Itoa(i)), n})
		}
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i].hash < r.points[j].hash })
	return r
}

// Replicas returns up to n distinct nodes for key, walking clockwise from its hash.
func (r *Ring) Replicas(key string, n int) []string {
	if n > r.nodes {
		n = r.nodes
	}
	h := hash(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	seen := make(map[string]bool, n)
	out := make([]string, 0, n)
	for i := 0; len(out) < n && i < len(r.points); i++ {
		p := r.points[(start+i)%len(r.points)]
		if !seen[p.node] {
			seen[p.node] = true
			out = append(out, p.node)
		}
	}
	return out
}
