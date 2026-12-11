package meowcaller

import (
	"fmt"
	"sort"
	"strings"

	waBinary "github.com/polymorfa/hypermeow/binary"
)

// logCallNode logs every inbound <call> stanza: its action, the device that
// sent it and its shape. Mid-call drops ("terminate" with no reason, relays
// moving) left no trace before; byte payloads (keys, tokens) are logged only
// by length.
func (e *engine) logCallNode(callNode, action *waBinary.Node) {
	ag := action.AttrGetter()
	e.c.log.Info().
		Str("action", action.Tag).
		Str("call_id", ag.OptionalString("call-id")).
		Str("from", callNode.AttrGetter().OptionalString("from")).
		Str("node", nodeShape(action, 0)).
		Msg("call stanza")
}

// nodeShape renders a node as tag[attrs]{children}, byte content as its length.
func nodeShape(n *waBinary.Node, depth int) string {
	var b strings.Builder
	b.WriteString(n.Tag)
	if len(n.Attrs) > 0 {
		keys := make([]string, 0, len(n.Attrs))
		for k := range n.Attrs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteByte('[')
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(' ')
			}
			fmt.Fprintf(&b, "%s=%v", k, n.Attrs[k])
		}
		b.WriteByte(']')
	}
	switch c := n.Content.(type) {
	case []byte:
		fmt.Fprintf(&b, "(%dB)", len(c))
	case []waBinary.Node:
		if depth >= 3 {
			fmt.Fprintf(&b, "{%d…}", len(c))
			break
		}
		b.WriteByte('{')
		for i := range c {
			if i > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(nodeShape(&c[i], depth+1))
		}
		b.WriteByte('}')
	}
	return b.String()
}
