package meowcaller

import (
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
)

func TestNodeShapeHidesBytes(t *testing.T) {
	n := waBinary.Node{Tag: "relay", Attrs: waBinary.Attrs{"uuid": "u1", "call-id": "C"}, Content: []waBinary.Node{
		{Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: []byte("secret-token")},
		{Tag: "te2", Attrs: waBinary.Attrs{"relay_name": "ams4c01"}, Content: []byte{1, 2, 3, 4, 5, 6}},
	}}
	got := nodeShape(&n, 0)
	want := "relay[call-id=C uuid=u1]{token[id=0](12B) te2[relay_name=ams4c01](6B)}"
	if got != want {
		t.Fatalf("nodeShape:\n got %s\nwant %s", got, want)
	}
}
