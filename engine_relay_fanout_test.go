package meowcaller

import (
	"errors"
	"testing"
)

// A call whose last relay dropped keeps its audio send loop alive while the
// recovery redials, and only fails sends once the recovery closes the fanout
// (wa-sip#xy7e: the loop stopping left the call one-way after the redial).
func TestRelayFanoutSendDuringRedial(t *testing.T) {
	f := newRelayFanout(nil, nil, nil)
	if _, err := f.Send([]byte{1}); err == nil {
		t.Fatal("empty fanout without a recovery: Send succeeded, want an error")
	}

	f.onLost = func(string, error) {}
	if n, err := f.Send([]byte{1, 2}); err != nil || n != 2 {
		t.Fatalf("empty fanout while redialing: Send = %d, %v; want 2, nil", n, err)
	}

	if !f.closeIfEmpty() {
		t.Fatal("closeIfEmpty on an empty fanout returned false")
	}
	if _, err := f.Send([]byte{1}); !errors.Is(err, errFanoutClosed) {
		t.Fatalf("closed fanout: Send err = %v, want errFanoutClosed", err)
	}
}
