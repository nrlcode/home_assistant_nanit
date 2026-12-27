package stream

import (
	"context"
	"testing"
	"time"

	"github.com/indiefan/home_assistant_nanit/pkg/baby"
	"github.com/indiefan/home_assistant_nanit/pkg/rtmpserver"
	"github.com/notedit/rtmp/av"
)

func TestHybridDropoutWhileRelayReconnecting(t *testing.T) {
	states := baby.NewStateManager()
	srv := rtmpserver.NewRTMPServer(states)
	defer srv.Close()
	p := NewHybridStreamPool(HybridStreamPoolConfig{BabyUID: "one", StateManager: states, RTMPServer: srv, RTMPClient: newFakeRTMPClient(), StallThreshold: 50 * time.Millisecond})
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.started = true
	p.configureStallDetection()
	defer p.StopLocalStream(context.Background())
	b := srv.GetBroadcaster("one")
	sub := b.Subscribe()
	defer sub.Unsubscribe()
	frame := av.Packet{Type: av.H264, IsKeyFrame: true, Time: time.Second}
	b.Broadcast(frame, HybridSourceLocal)
	select {
	case <-sub.Packets():
	default:
		t.Fatal("initial local frame missing")
	}
	// The publisher closes while the cloud connection is unavailable.
	// No additional local packets arrive to re-arm the one-shot stall callback.
	deadline := time.Now().Add(2500 * time.Millisecond)
	for time.Now().Before(deadline) {
		p.mu.RLock()
		retried := !p.lastLocalRetry.IsZero()
		p.mu.RUnlock()
		if retried && b.IsPendingSwitch() {
			break
		}
		time.Sleep(time.Millisecond * 10)
	}
	if !b.IsPendingSwitch() {
		t.Error("a later cloud keyframe will be filtered after a simultaneous outage")
	}
	p.mu.RLock()
	retried := !p.lastLocalRetry.IsZero()
	p.mu.RUnlock()
	if !retried {
		t.Error("no local retry after a stall without a connected backup")
	}
	b.Broadcast(frame, HybridSourceRemote)
	select {
	case <-sub.Packets():
	case <-time.After(time.Second):
		t.Fatal("Frigate never received the recovered cloud feed")
	}
	b.Broadcast(frame, HybridSourceLocal)
	select {
	case <-sub.Packets():
	case <-time.After(time.Second):
		t.Fatal("local video never reclaimed the feed")
	}
}

func TestLocalRetryIndependentOfCloudAndOtherCamera(t *testing.T) {
	states := baby.NewStateManager()
	srv := rtmpserver.NewRTMPServer(states)
	defer srv.Close()
	makePool := func(uid string, remote bool) *HybridStreamPool {
		p := NewHybridStreamPool(HybridStreamPoolConfig{BabyUID: uid, RTMPServer: srv, StateManager: states, PreferRemote: remote})
		p.ctx, p.cancel = context.WithCancel(context.Background())
		p.started = true
		p.remoteActive = true
		p.lastLocalRetry = time.Now().Add(-time.Hour)
		p.configureStallDetection()
		p.broadcaster.Broadcast(av.Packet{Type: av.H264, IsKeyFrame: true}, p.GetActiveSource())
		return p
	}
	failed, healthy := makePool("one", true), makePool("two", false)
	defer failed.StopLocalStream(context.Background())
	defer healthy.StopLocalStream(context.Background())
	old := healthy.lastLocalRetry
	healthy.tryRequestLocalStream()
	failed.tryRequestLocalStream()
	first := failed.lastLocalRetry
	if healthy.lastLocalRetry != old || failed.localRetryBackoff == 0 {
		t.Fatal("retry was not limited to the camera on cloud fallback")
	}
	failed.tryRequestLocalStream()
	if failed.lastLocalRetry != first {
		t.Fatal("retry was not rate limited")
	}
	failed.lastLocalRetry = time.Now().Add(-time.Hour)
	failed.tryRequestLocalStream()
	if failed.localRetryBackoff <= initialLocalBackoff {
		t.Fatal("no retry after unsuccessful recovery")
	}
	failed.broadcaster.Broadcast(av.Packet{Type: av.H264, IsKeyFrame: true}, HybridSourceLocal)
	failed.tryRequestLocalStream()
	if failed.localRetryBackoff != 0 || !failed.IsLocalActive() {
		t.Fatal("healthy camera did not clear backoff")
	}
}
