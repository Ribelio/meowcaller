package meowcaller

import (
	"errors"
	"sync"

	"github.com/purpshell/meowcaller/relay"
)

// relayFanout runs one logical media channel across every usable relay in the
// offer, mirroring the reference implementation's bind-to-all model: outbound
// packets broadcast to every relay, inbound merges from all of them.
//
// Phones run client-side relay election shortly after accept and move their
// media to whichever offered relay they measured closest — which is frequently
// not the first one listed. A callee bound to a single relay goes deaf at that
// moment (observed live as 5–8 comfort-noise packets then permanent silence;
// issues #21 and #22). Being connected everywhere makes the election
// outcome irrelevant. WhatsApp Web callers never migrate, which is why
// single-relay binding appeared to work when tested from web.
type relayFanout struct {
	chans  []*relay.RelayMediaChannel
	allocs [][]byte
	names  []string

	packets   chan []byte
	done      chan struct{}
	closeOnce sync.Once

	mu     sync.Mutex
	closed bool
	// onLost, when set, hears each relay whose connection dies and takes over
	// closing the fanout once none is left (it may redial first).
	onLost func(name string, err error)
}

// fanoutBacklog bounds merged inbound packets awaiting Recv. At 60ms audio
// cadence even a multi-relay burst sits far below this; overflow drops rather
// than blocks so one slow consumer can't stall the per-relay readers.
const fanoutBacklog = 256

var errFanoutClosed = errors.New("meowcaller: relay fanout closed")

// newRelayFanout takes ownership of the channels and their matching per-relay
// allocate payloads, and starts one reader per channel.
func newRelayFanout(chans []*relay.RelayMediaChannel, allocs [][]byte, names []string) *relayFanout {
	// Source of truth: https://github.com/JotaDev66/WaCalls/blob/edeb31f0427aba896639db503153b777a405eccf/internal/voip/transport/sctprelay.go#L105-L127
	f := &relayFanout{
		chans:   chans,
		allocs:  allocs,
		names:   names,
		packets: make(chan []byte, fanoutBacklog),
		done:    make(chan struct{}),
	}
	for _, ch := range chans {
		go f.readLoop(ch)
	}
	return f
}

func (f *relayFanout) readLoop(ch *relay.RelayMediaChannel) {
	buf := make([]byte, 2048)
	for {
		n, err := ch.Recv(buf)
		if err != nil {
			f.readerExited(ch, err)
			return
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		select {
		case f.packets <- pkt:
		case <-f.done:
			return
		default:
			// Backlog full. Live media prefers a dropped packet over a stalled
			// reader; audio recovers next frame, video on the next keyframe.
		}
	}
}

// readerExited drops a dead relay so Send stops writing to it. Without an
// onLost listener the fanout closes once the last relay is gone, so Recv
// unblocks with an error instead of waiting on relays that are all gone.
func (f *relayFanout) readerExited(ch *relay.RelayMediaChannel, err error) {
	f.mu.Lock()
	name := ""
	for i, c := range f.chans {
		if c != ch {
			continue
		}
		name = f.names[i]
		// Fresh slices: Send and ResendAllocates iterate copies taken under mu.
		f.chans = append(append([]*relay.RelayMediaChannel{}, f.chans[:i]...), f.chans[i+1:]...)
		f.allocs = append(append([][]byte{}, f.allocs[:i]...), f.allocs[i+1:]...)
		f.names = append(append([]string{}, f.names[:i]...), f.names[i+1:]...)
		break
	}
	last, closed, onLost := len(f.chans) == 0, f.closed, f.onLost
	f.mu.Unlock()
	_ = ch.Close()
	switch {
	case closed:
	case onLost != nil:
		onLost(name, err)
	case last:
		f.Close()
	}
}

// add joins a newly dialed relay, replacing nothing: a relay is dropped from
// the fanout when its connection dies. Returns false (and closes ch) when the
// fanout is already closed.
func (f *relayFanout) add(ch *relay.RelayMediaChannel, alloc []byte, name string) bool {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		_ = ch.Close()
		return false
	}
	f.chans = append(append([]*relay.RelayMediaChannel{}, f.chans...), ch)
	f.allocs = append(append([][]byte{}, f.allocs...), alloc)
	f.names = append(append([]string{}, f.names...), name)
	f.mu.Unlock()
	go f.readLoop(ch)
	return true
}

// relayNames lists the relays the fanout is connected to now.
func (f *relayFanout) relayNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.names...)
}

// closeIfEmpty closes the fanout when no relay is left, ending the media loop.
func (f *relayFanout) closeIfEmpty() bool {
	f.mu.Lock()
	empty := len(f.chans) == 0
	f.mu.Unlock()
	if empty {
		f.Close()
	}
	return empty
}

// Send broadcasts one packet to every relay, succeeding if at least one relay
// accepted it. The peer reads our stream from whichever relay it elected, and
// the others simply discard.
//
// While a recovery owns the fanout (onLost set), a packet no relay took is
// dropped, not an error: the audio send loop ends on its first error, so the
// call would stay one-way after the redial brings a relay back (wa-sip#xy7e).
// The fanout closes, and Send fails, once the recovery gives up.
func (f *relayFanout) Send(data []byte) (int, error) {
	// Source of truth: https://github.com/JotaDev66/WaCalls/blob/edeb31f0427aba896639db503153b777a405eccf/internal/voip/transport/sctprelay.go#L345-L355
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return 0, errFanoutClosed
	}
	chans, recovering := f.chans, f.onLost != nil
	f.mu.Unlock()

	sent := false
	var lastErr error
	for _, ch := range chans {
		if _, err := ch.Send(data); err != nil {
			lastErr = err
			continue
		}
		sent = true
	}
	if !sent {
		if recovering {
			return len(data), nil
		}
		if lastErr == nil {
			lastErr = errFanoutClosed
		}
		return 0, lastErr
	}
	return len(data), nil
}

// Recv pops the next packet from any relay into buf, blocking like the
// single-channel Recv it replaces.
func (f *relayFanout) Recv(buf []byte) (int, error) {
	select {
	case pkt := <-f.packets:
		n := copy(buf, pkt)
		return n, nil
	case <-f.done:
		// Drain anything already merged before reporting closure.
		select {
		case pkt := <-f.packets:
			n := copy(buf, pkt)
			return n, nil
		default:
			return 0, errFanoutClosed
		}
	}
}

// ResendAllocates re-sends each relay its own allocate payload. Allocates embed
// the relay-specific token and XOR-encoded endpoint, so they must never be
// broadcast: relay A's allocate is meaningless to relay B.
func (f *relayFanout) ResendAllocates() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return errFanoutClosed
	}
	chans, allocs := f.chans, f.allocs
	f.mu.Unlock()

	sent := false
	var lastErr error
	for i, ch := range chans {
		if i >= len(allocs) || allocs[i] == nil {
			continue
		}
		if _, err := ch.Send(allocs[i]); err != nil {
			lastErr = err
			continue
		}
		sent = true
	}
	if !sent && lastErr != nil {
		return lastErr
	}
	return nil
}

// BufferedAmount is the largest send backlog among the relays. The peer reads
// from whichever relay it elected, so the video sender treats the fanout as
// congested as soon as any relay is.
func (f *relayFanout) BufferedAmount() uint64 {
	f.mu.Lock()
	chans := f.chans
	f.mu.Unlock()
	var most uint64
	for _, ch := range chans {
		most = max(most, ch.BufferedAmount())
	}
	return most
}

// PrimarySend writes to the first relay only. The experimental group-call path
// keeps its original single-relay semantics; only 1:1 calls fan out.
func (f *relayFanout) PrimarySend(data []byte) (int, error) {
	f.mu.Lock()
	if f.closed || len(f.chans) == 0 {
		f.mu.Unlock()
		return 0, errFanoutClosed
	}
	primary := f.chans[0]
	f.mu.Unlock()
	return primary.Send(data)
}

// fanout is the relay fanout the link carries, or nil once a group relay
// migration has swapped a single channel in.
func (l *relayLink) fanout() *relayFanout {
	ch, _ := l.current()
	f, _ := ch.(*relayFanout)
	return f
}

// PrimarySend writes to the fanout's first relay only, or to the single
// channel the link carries. Group allocations are relay-specific state.
func (l *relayLink) PrimarySend(data []byte) (int, error) {
	if f := l.fanout(); f != nil {
		return f.PrimarySend(data)
	}
	return l.Send(data)
}

func (f *relayFanout) Close() error {
	f.closeOnce.Do(func() {
		f.mu.Lock()
		f.closed = true
		chans := f.chans
		f.mu.Unlock()
		close(f.done)
		for _, ch := range chans {
			_ = ch.Close()
		}
	})
	return nil
}

// rtpReplayFilter drops RTP packets already seen on (ssrc, seq). With every
// relay bridging the same session, one packet can arrive once per relay;
// duplicates reaching the playout buffer read as a zero-timestamp delta, which
// resets it and audibly glitches the stream. A 1024-slot ring per SSRC covers
// ~61s of 60ms audio frames — far beyond any realistic reorder window.
type rtpReplayFilter struct {
	streams map[uint32]*replayRing
}

type replayRing struct {
	seen   [1024 / 64]uint64
	seq    [1024]uint16
	primed bool
}

func newRtpReplayFilter() *rtpReplayFilter {
	return &rtpReplayFilter{streams: make(map[uint32]*replayRing)}
}

// Duplicate records (ssrc, seq) and reports whether it was already seen.
func (r *rtpReplayFilter) Duplicate(ssrc uint32, seq uint16) bool {
	ring, ok := r.streams[ssrc]
	if !ok {
		ring = &replayRing{}
		r.streams[ssrc] = ring
	}
	slot := int(seq) % 1024
	word, bit := slot/64, uint(slot%64)
	if ring.primed && ring.seen[word]&(1<<bit) != 0 && ring.seq[slot] == seq {
		return true
	}
	ring.primed = true
	ring.seen[word] |= 1 << bit
	ring.seq[slot] = seq
	return false
}
