package main

import (
	"flag"
	"log"
	"net/http"
	"strings"

	"github.com/gerardrecinto/quorum-store-lab/store"
)

func main() {
	id := flag.String("id", "n1", "this node's id")
	listen := flag.String("listen", ":8080", "listen address")
	peers := flag.String("peers", "", "comma list of id=url, including this node")
	rf := flag.Int("rf", 3, "replication factor")
	flag.Parse()

	pm := map[string]string{}
	for _, p := range strings.Split(*peers, ",") {
		kv := strings.SplitN(p, "=", 2)
		if len(kv) == 2 {
			pm[kv[0]] = kv[1]
		}
	}
	if _, ok := pm[*id]; !ok {
		log.Fatalf("peers must include this node (%s)", *id)
	}
	n := store.NewNode(store.Config{ID: *id, Peers: pm, RF: *rf, HintsEnabled: true})
	log.Printf("node %s listening on %s with %d peers", *id, *listen, len(pm))
	log.Fatal(http.ListenAndServe(*listen, n.Handler()))
}
