package meowcaller

import (
	"bytes"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// offerAck is the server's ack of an outgoing offer: two allocated relays and the
// callee devices the offer reached.
func offerAck(devices ...types.JID) *waBinary.Node {
	deviceNodes := make([]waBinary.Node, len(devices))
	for i, d := range devices {
		deviceNodes[i] = waBinary.Node{Tag: "device", Attrs: waBinary.Attrs{"jid": d}}
	}
	return &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "type": "offer"}, Content: []waBinary.Node{
		{Tag: "relay", Attrs: waBinary.Attrs{"call-id": "CID"}, Content: []waBinary.Node{
			{Tag: "te2", Attrs: waBinary.Attrs{"relay_name": "fra3c01", "c2r_rtt": "12"}, Content: []byte{57, 144, 249, 57, 0x0d, 0x96}},
			{Tag: "te2", Attrs: waBinary.Attrs{"relay_name": "ams4c01"}, Content: []byte{57, 145, 5, 57, 0x0d, 0x96}},
		}},
		{Tag: "user", Attrs: waBinary.Attrs{"jid": peerJID()}, Content: deviceNodes},
	}}
}

// The caller announces every relay its offer was allocated, to the devices the
// offer reached, with an id the server acks (wa-sip#5pk7).
func TestOfferAckAnnouncesEachRelayToCalleeDevices(t *testing.T) {
	eng, _ := testEngineWithOutgoingCall()
	sent := recordCallNodes(eng)
	eng.onCallAck(offerAck(peerDevice(0), peerDevice(36)))

	want := []struct {
		name    string
		latency uint32
		addr    []byte
	}{
		{"fra3c01", 12, []byte{57, 144, 249, 57, 0x0d, 0x96}},
		{"ams4c01", defaultCallerRelayLatencyMs, []byte{57, 145, 5, 57, 0x0d, 0x96}},
	}
	if len(*sent) != len(want) {
		t.Fatalf("sent %d stanzas, want %d relaylatency", len(*sent), len(want))
	}
	for i, node := range *sent {
		rl := node.GetChildren()[0]
		kids := rl.GetChildren()
		if rl.Tag != "relaylatency" || len(kids) != 2 || node.AttrGetter().OptionalString("id") == "" ||
			node.AttrGetter().JID("to") != peerJID() || rl.AttrGetter().JID("call-creator") != creatorJID() {
			t.Fatalf("stanza %d = %v, want relaylatency to the peer with an id and a destination", i, node)
		}
		te, dest := kids[0], kids[1]
		if te.AttrGetter().String("relay_name") != want[i].name ||
			decodeLatency(te.AttrGetter().String("latency")) != want[i].latency ||
			!bytes.Equal(nodeBytes(&te), want[i].addr) {
			t.Fatalf("stanza %d te = %v, want %+v", i, te, want[i])
		}
		tos := dest.GetChildren()
		if dest.Tag != "destination" || len(tos) != 2 ||
			tos[0].AttrGetter().JID("jid") != peerDevice(0) || tos[1].AttrGetter().JID("jid") != peerDevice(36) {
			t.Fatalf("stanza %d destination = %v, want the two acked devices", i, dest)
		}
	}
}

func TestIncomingCallAckAnnouncesNoRelays(t *testing.T) {
	eng, _ := testEngineWithIncomingCall()
	sent := recordCallNodes(eng)
	eng.onCallAck(offerAck(peerDevice(0)))
	if len(*sent) != 0 {
		t.Fatalf("an inbound call sent %d stanzas on a call ack", len(*sent))
	}
}

// The caller answers the callee's accept with one <transport> to the answering
// device, as a phone caller does; a repeated accept sends no second one (wa-sip#5pk7).
func TestPeerAcceptAnswersWithCallerTransportOnce(t *testing.T) {
	eng, _ := testEngineWithOutgoingCall()
	sent := recordCallNodes(eng)
	accept := &events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{From: peerDevice(36), CallID: "CID", CallCreator: creatorJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	}
	eng.onAccept(accept)
	eng.onAccept(accept)

	var transports []waBinary.Node
	for _, node := range *sent {
		if node.GetChildren()[0].Tag == "transport" {
			transports = append(transports, node)
		}
	}
	if len(transports) != 1 {
		t.Fatalf("sent %d transports, want 1", len(transports))
	}
	node := transports[0]
	tr := node.GetChildren()[0]
	ag := tr.AttrGetter()
	if node.AttrGetter().JID("to") != peerDevice(36) || node.AttrGetter().OptionalString("id") == "" ||
		ag.String("call-id") != "CID" || ag.JID("call-creator") != creatorJID() ||
		ag.String("p2p-cand-round") != "1" || ag.String("transport-message-type") != "1" {
		t.Fatalf("transport = %v, want round 1 type 1 to the answering device with an id", node)
	}
	net := tr.GetChildren()
	if len(net) != 1 || net[0].Tag != "net" || net[0].AttrGetter().String("medium") != "2" || net[0].AttrGetter().String("protocol") != "0" {
		t.Fatalf("transport children = %v, want <net medium=2 protocol=0>", net)
	}
}
