package rtmpserver

import (
	"testing"
	"time"

	"github.com/notedit/rtmp/av"
)

// TestHybridFailoverContinuity verifies the viewer broadcaster persists
// across local↔cloud source switches (no subscriber replacement),
// timestamps stay monotonic, and cancellation/close is clean.
func TestHybridFailoverContinuity(t *testing.T) {
	pb := NewPersistentBroadcaster("baby1")
	defer pb.Close()

	sub := pb.Subscribe()
	if sub == nil {
		t.Fatal("Subscribe returned nil")
	}
	defer sub.Unsubscribe()

	pb.SetActiveSource(SourceIDLocal)
	localFn := pb.GetBroadcastFunc(SourceIDLocal)
	remoteFn := pb.GetBroadcastFunc(SourceIDRemote)

	mkPkt := func(ts time.Duration) av.Packet {
		return av.Packet{Type: av.H264, IsKeyFrame: true, Time: ts, Data: []byte{0x01}}
	}

	// Local packets.
	localFn(mkPkt(1000))
	localFn(mkPkt(1040))

	// Switch to remote without replacing the broadcaster.
	pb.RequestSourceSwitch(SourceIDRemote)
	remoteFn(mkPkt(2000))

	// Back to local.
	pb.RequestSourceSwitch(SourceIDLocal)
	localFn(mkPkt(3000))

	if got := pb.BabyUID(); got != "baby1" {
		t.Errorf("BabyUID = %q, want baby1", got)
	}
	if n := pb.SubscriberCount(); n != 1 {
		t.Errorf("SubscriberCount = %d, want 1 (viewer preserved)", n)
	}
	// A short read must fail the test, including a lost handoff in either direction.
	var last time.Duration
	for i := range 4 {
		pkt := nextFrame(t, sub)
		if i > 0 && pkt.Time <= last {
			t.Fatalf("timestamp did not advance: %v -> %v", last, pkt.Time)
		}
		last = pkt.Time
	}
}
