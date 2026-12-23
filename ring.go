package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

type Peer struct {
	ID  string
	URL string
}
type point struct {
	hash uint64
	peer Peer
}
type Ring struct{ points []point }

func hash(s string) uint64 { h := sha256.Sum256([]byte(s)); return binary.BigEndian.Uint64(h[:8]) }
func NewRing(peers []Peer, virtual int) (*Ring, error) {
	if len(peers) == 0 || virtual < 1 {
		return nil, fmt.Errorf("empty ring")
	}
	seen := map[string]bool{}
	r := &Ring{}
	for _, p := range peers {
		if p.ID == "" || p.URL == "" || seen[p.ID] {
			return nil, fmt.Errorf("invalid peer")
		}
		seen[p.ID] = true
		for i := 0; i < virtual; i++ {
			r.points = append(r.points, point{hash(fmt.Sprintf("%s#%d", p.ID, i)), p})
		}
	}
	sort.Slice(r.points, func(i, j int) bool {
		if r.points[i].hash == r.points[j].hash {
			return r.points[i].peer.ID < r.points[j].peer.ID
		}
		return r.points[i].hash < r.points[j].hash
	})
	return r, nil
}
func (r *Ring) Replicas(key string, count int) []Peer {
	if count <= 0 {
		return nil
	}
	h := hash(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	seen := map[string]bool{}
	var out []Peer
	for i := 0; i < len(r.points) && len(out) < count; i++ {
		p := r.points[(start+i)%len(r.points)].peer
		if !seen[p.ID] {
			seen[p.ID] = true
			out = append(out, p)
		}
	}
	return out
}
