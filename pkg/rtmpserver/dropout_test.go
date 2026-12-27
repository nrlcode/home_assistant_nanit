package rtmpserver

import (
	"testing"
	"time"

	"github.com/notedit/rtmp/av"
)

func nextFrame(t *testing.T, sub *Subscription) av.Packet {
	t.Helper()
	select {
	case pkt, ok := <-sub.Packets():
		if !ok {
			t.Fatal("subscription closed during recovery")
		}
		return pkt
	default:
		t.Fatal("expected a packet after synchronous broadcast")
		return av.Packet{}
	}
}

func TestStandbyDecoderHeadersSurviveSwitch(t *testing.T) {
	b := NewPersistentBroadcaster("one")
	defer b.Close()
	b.SetActiveSource(SourceIDLocal)
	b.Broadcast(av.Packet{Type: av.H264DecoderConfig, Data: []byte("local")}, SourceIDLocal)
	b.Broadcast(av.Packet{Type: av.H264DecoderConfig, Data: []byte("cloud")}, SourceIDRemote)
	b.Broadcast(av.Packet{Type: av.H264, IsKeyFrame: true}, SourceIDLocal)
	sub := b.Subscribe()
	defer sub.Unsubscribe()
	if hdr := nextFrame(t, sub); string(hdr.Data) != "local" {
		t.Fatal("standby replaced live headers early")
	}
	b.RequestSourceSwitch(SourceIDRemote)
	b.Broadcast(av.Packet{Type: av.H264, IsKeyFrame: true}, SourceIDRemote)
	if hdr := nextFrame(t, sub); string(hdr.Data) != "cloud" {
		t.Fatalf("wrong decoder configuration on failover: %q", hdr.Data)
	}
}

func TestStallBeforeFirstKeyframe(t *testing.T) {
	b := NewPersistentBroadcaster("one")
	defer b.Close()
	b.SetActiveSource(SourceIDLocal)
	called := make(chan int, 1)
	b.SetStallConfig(&StallConfig{Threshold: time.Millisecond, Callback: func(id int) { called <- id }})
	time.Sleep(5 * time.Millisecond)
	b.checkForStall()
	select {
	case id := <-called:
		if id != SourceIDLocal {
			t.Fatalf("stalled source %d", id)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("silent first publisher never triggered recovery")
	}
}

// A nominal 33ms step collapses into a duplicate timestamp when the
// downstream recorder rounds to the camera's five-frames-per-second clock.
func TestSwitchPreservesCameraCadence(t *testing.T) {
	b := NewPersistentBroadcaster("one")
	defer b.Close()
	b.SetActiveSource(SourceIDLocal)
	sub := b.Subscribe()
	defer sub.Unsubscribe()
	for i := 0; i < 5; i++ {
		b.Broadcast(av.Packet{Type: av.H264, IsKeyFrame: i == 0, Time: time.Duration(i) * 200 * time.Millisecond}, SourceIDLocal)
		nextFrame(t, sub)
	}
	b.Broadcast(av.Packet{Type: av.AAC, Time: 970 * time.Millisecond}, SourceIDLocal)
	nextFrame(t, sub)
	b.RequestSourceSwitch(SourceIDRemote)
	b.Broadcast(av.Packet{Type: av.H264, IsKeyFrame: true, Time: time.Hour}, SourceIDRemote)
	if got := nextFrame(t, sub).Time; got != time.Second {
		t.Errorf("first remote video frame at %v, want 1s", got)
	}
	b.Broadcast(av.Packet{Type: av.H264, IsKeyFrame: true, Time: 0}, SourceIDRemote)
	if got := nextFrame(t, sub).Time; got != 1200*time.Millisecond {
		t.Errorf("after timestamp reset got %v, want 1.2s", got)
	}
}

func TestAudioCannotHideStalledVideoOrStealRecovery(t *testing.T) {
	b := NewPersistentBroadcaster("one")
	defer b.Close()
	b.SetActiveSource(SourceIDLocal)
	b.SetStallConfig(&StallConfig{Threshold: time.Second, PreferredSourceID: SourceIDLocal, FallbackSourceID: SourceIDRemote, Callback: func(int) {}})
	keyframe := av.Packet{Type: av.H264, IsKeyFrame: true}
	b.Broadcast(keyframe, SourceIDLocal)
	b.mu.Lock()
	b.lastVideo = time.Now().Add(-time.Minute)
	b.mu.Unlock()
	b.Broadcast(av.Packet{Type: av.AAC}, SourceIDLocal)
	b.checkForStall()
	if !b.IsPendingSwitch() {
		t.Fatal("audio masked stalled video")
	}
	b.Broadcast(av.Packet{Type: av.H264}, SourceIDLocal)
	b.Broadcast(av.Packet{Type: av.H264}, SourceIDRemote)
	if !b.IsPendingSwitch() {
		t.Fatal("inter-frame canceled pending switch")
	}
	b.Broadcast(keyframe, SourceIDLocal)
	b.Broadcast(keyframe, SourceIDRemote)
	if b.IsPendingSwitch() || b.ActiveSourceID() != SourceIDLocal {
		t.Fatal("late standby frame took over healthy local video")
	}
}
