package meowcaller

import (
	"context"
	"sync"
	"time"
)

// relayRedialBackoff spaces the redial attempts for a relay a live 1:1 call
// lost. A relay that closed on us mid-call left the call deaf until someone
// hung up; WhatsApp's own clients keep talking through such a close.
var relayRedialBackoff = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 15 * time.Second}

// relayRecovery keeps a live 1:1 call's fanout connected: it redials a relay
// whose connection dies, and dials relays a mid-call <relay> update adds.
type relayRecovery struct {
	e      *engine
	ctx    context.Context
	callID string
	f      *relayFanout
	ssrcs  [9]uint32

	mu      sync.Mutex
	dialing map[string]bool
}

func (e *engine) recoverRelays(ctx context.Context, callID string, f *relayFanout, ssrcs [9]uint32) *relayRecovery {
	r := &relayRecovery{e: e, ctx: ctx, callID: callID, f: f, ssrcs: ssrcs, dialing: map[string]bool{}}
	f.mu.Lock()
	f.onLost = r.lost
	f.mu.Unlock()
	return r
}

func (r *relayRecovery) lost(name string, err error) {
	r.e.c.log.Warn().Err(err).Str("call_id", r.callID).Str("relay_name", name).
		Strs("still_connected", r.f.relayNames()).Msg("relay connection lost; redialing")
	if !r.dial(name, relayRedialBackoff) && r.f.closeIfEmpty() {
		r.e.c.log.Warn().Str("call_id", r.callID).Msg("every relay is gone; ending media")
	}
}

// sync dials every relay in the call's current relay data the fanout lacks.
func (r *relayRecovery) sync() {
	rd := r.e.currentRelay(r.callID)
	if rd == nil {
		return
	}
	have := map[string]bool{}
	for _, n := range r.f.relayNames() {
		have[n] = true
	}
	for i := range rd.endpoints {
		if name := rd.endpoints[i].relayName; name != "" && !have[name] {
			go r.dial(name, []time.Duration{0})
		}
	}
}

// dial connects the named relay from the call's latest relay data, waiting
// out each backoff before an attempt. False means it was not joined.
func (r *relayRecovery) dial(name string, backoff []time.Duration) bool {
	r.mu.Lock()
	if r.dialing[name] {
		r.mu.Unlock()
		return false
	}
	r.dialing[name] = true
	r.mu.Unlock()
	defer func() { r.mu.Lock(); delete(r.dialing, name); r.mu.Unlock() }()

	log := r.e.c.log.With().Str("call_id", r.callID).Str("relay_name", name).Logger()
	for attempt, wait := range backoff {
		select {
		case <-r.ctx.Done():
			return false
		case <-time.After(wait):
		}
		rd := r.e.currentRelay(r.callID)
		if rd == nil {
			return false
		}
		var ep *relayEndpoint
		for i := range rd.endpoints {
			if rd.endpoints[i].relayName == name && len(rd.endpoints[i].addresses) > 0 {
				ep = &rd.endpoints[i]
				break
			}
		}
		if ep == nil {
			log.Warn().Msg("relay no longer offered; not redialing")
			return false
		}
		// NOT VALIDATED: whether a relay accepts the call's original token on a
		// fresh association is unknown; the log of the next lost relay says.
		ch, alloc, err := r.e.connectOneRelay(r.ctx, rd, ep, r.ssrcs)
		if err != nil {
			log.Warn().Err(err).Int("attempt", attempt+1).Msg("relay redial failed")
			continue
		}
		if !r.f.add(ch, alloc, name) {
			return false
		}
		log.Info().Int("attempt", attempt+1).Strs("connected", r.f.relayNames()).Msg("relay rejoined")
		return true
	}
	return false
}

func (e *engine) currentRelay(callID string) *relayData {
	e.mu.Lock()
	defer e.mu.Unlock()
	if m := e.calls[callID]; m != nil {
		return m.relay
	}
	return nil
}

// peerAudioGap is how long a live call may go without a decoded peer frame
// before it is logged. Peers send DTX frames several times a second even in
// silence, so a gap this long means their media is not reaching us.
const peerAudioGap = 5 * time.Second

// watchPeerAudio logs when the peer's audio stops and resumes mid-call, with the
// relays connected at that moment: the trace a "neither side hears the other"
// report needs.
func watchPeerAudio(ctx context.Context, e *engine, callID string, call *Call, f *relayFanout) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var since time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		last := call.lastInboundAudio.Load()
		if last == 0 {
			continue // not flowing yet
		}
		gap := time.Since(time.Unix(0, last))
		switch {
		case gap >= peerAudioGap && since.IsZero():
			since = time.Unix(0, last)
			e.c.log.Warn().Str("call_id", callID).Dur("gap", gap.Round(time.Second)).
				Strs("connected", f.relayNames()).Msg("peer audio stopped")
		case gap < peerAudioGap && !since.IsZero():
			e.c.log.Info().Str("call_id", callID).Dur("silent_for", time.Unix(0, last).Sub(since).Round(time.Second)).
				Strs("connected", f.relayNames()).Msg("peer audio resumed")
			since = time.Time{}
		}
	}
}
