package marshal

import (
	"reflect"
	"slices"

	"github.com/parquet-tools/parquet-go/internal/schema"
)

// jsonNode is a JSON value waiting to be written at the schema element at Index and its levels.
type jsonNode struct {
	Val   reflect.Value
	Index int32
	RL    int32
	DL    int32
}

// nodePool hands out reusable nodes, and reset takes them all back for the next row.
type nodePool struct {
	nodes []*jsonNode
	used  int
	peak  int // the most nodes one row has taken since the last trim
}

func newNodePool(n int) *nodePool {
	p := &nodePool{nodes: make([]*jsonNode, n)}
	for i := range p.nodes {
		p.nodes[i] = new(jsonNode)
	}
	return p
}

func (p *nodePool) get() *jsonNode {
	if p.used == len(p.nodes) {
		p.nodes = append(p.nodes, new(jsonNode))
	}
	p.used++
	return p.nodes[p.used-1]
}

// reset takes back every node handed out, emptied so none keeps a decoded JSON value alive.
func (p *nodePool) reset() {
	for _, n := range p.nodes[:p.used] {
		*n = jsonNode{}
	}
	p.peak = max(p.peak, p.used)
	p.used = 0
}

// trim drops the nodes past the peak when it is far below them, and reports whether it did.
func (p *nodePool) trim() bool {
	// Like resetKeyMap, keep nodes rows still use, so a run of large rows does not rebuild them.
	keep := p.peak
	p.peak = 0
	if len(p.nodes) <= 4*keep {
		return false
	}
	p.nodes = slices.Clone(p.nodes[:keep])
	return true
}

// isGroup reports whether element idx holds children; the root is a group even when it has none.
func isGroup(schemaHandler *schema.SchemaHandler, idx int32) bool {
	return idx == 0 || schemaHandler.SchemaElements[idx].GetNumChildren() > 0
}
