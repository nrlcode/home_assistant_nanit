package rtmpserver

import (
	"sync"
	"time"

	"github.com/notedit/rtmp/av"
	"github.com/rs/zerolog/log"
)

// StallCallback is called when a stream stall is detected
// sourceID indicates which source stalled
type StallCallback func(sourceID int)

// StallConfig configures stall detection behavior
type StallConfig struct {
	// Threshold is how long without video before triggering stall callback
	Threshold time.Duration
	// Callback is called when stall is detected (only once per stall)
	Callback StallCallback

	// When configured, arm the fallback even if it is still reconnecting.
	// The preferred source can always reclaim the stream on a keyframe.
	PreferredSourceID int
	FallbackSourceID  int
	// OnHealth reports stalls and the first video after startup, a stall or a switch.
	// It runs in frame order and must not call back into the broadcaster.
	OnHealth func(sourceID int, flowing bool)
}

// PersistentBroadcaster is a broadcaster that persists across source switches.
// It handles timestamp remapping to ensure stream continuity when switching
// between local (camera) and remote (cloud) sources.
//
// Key features:
// - Subscribers are never disconnected during source switches
// - Timestamps are remapped to be monotonically increasing
// - Header packets are stored and sent to new subscribers
// - Headers are replaced when source changes
// - Stall detection with callback for hot standby switching
// - Active source filtering - only forwards packets from active source
type PersistentBroadcaster struct {
	babyUID string

	mu           sync.RWMutex
	subscribers  map[*Subscription]struct{}
	headers      map[int][]av.Packet
	headerSource int
	closed       bool

	// Timestamp remapping state
	// mu also serializes source selection, timestamps and subscriber delivery.
	lastSourceID       int
	lastTimestamp      time.Duration
	lastVideoTimestamp time.Duration
	frameInterval      time.Duration
	timestampOffset    time.Duration
	initialized        bool

	// Active source filtering (for hot standby)
	activeSourceID  int  // Only forward packets from this source (0 = accept all)
	activeSourceSet bool // Whether active source filtering is enabled

	// Keyframe-aligned switching
	pendingSourceID     int  // Source we want to switch to (waiting for keyframe)
	pendingSourceSwitch bool // Whether we're waiting for a keyframe from pendingSourceID
	keyframeReceived    bool // Whether we've received a keyframe from current active source

	// Diagnostic tracking
	lastVideo      time.Time
	watchingSince  time.Time
	droppedPackets int64

	// Stall detection
	stallMu        sync.Mutex // Serializes stall checker start/stop operations
	stallConfig    *StallConfig
	stallDetected  bool // true if we've already called callback for current stall
	stallCheckStop chan struct{}
	stallCheckWg   sync.WaitGroup
}

// Subscription represents a subscriber to the broadcaster
type Subscription struct {
	pktChan     chan av.Packet
	broadcaster *PersistentBroadcaster
}

// NewPersistentBroadcaster creates a new persistent broadcaster for the given baby
func NewPersistentBroadcaster(babyUID string) *PersistentBroadcaster {
	return &PersistentBroadcaster{
		babyUID:     babyUID,
		subscribers: make(map[*Subscription]struct{}),
		headers:     make(map[int][]av.Packet),
	}
}

// BabyUID returns the baby UID this broadcaster is for
func (pb *PersistentBroadcaster) BabyUID() string {
	return pb.babyUID
}

// SetActiveSource sets which source ID should be forwarded to subscribers.
// Only packets from this source will be broadcast. Call with sourceID=0 to disable filtering.
// This switches immediately without waiting for a keyframe (use RequestSourceSwitch for graceful switching).
func (pb *PersistentBroadcaster) SetActiveSource(sourceID int) {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	if sourceID == 0 {
		pb.activeSourceSet = false
		pb.pendingSourceSwitch = false
		log.Debug().Str("baby_uid", pb.babyUID).Msg("Active source filtering disabled")
	} else {
		pb.activeSourceID = sourceID
		pb.headerSource = sourceID
		pb.activeSourceSet = true
		pb.keyframeReceived = false // Reset - need keyframe from new source
		pb.pendingSourceSwitch = false
		log.Info().Str("baby_uid", pb.babyUID).Int("source_id", sourceID).Msg("Active source set (immediate)")
	}
}

// RequestSourceSwitch requests a switch to a new source, but waits for a keyframe
// from that source before actually switching. This ensures the decoder gets a clean
// starting point and prevents video artifacts.
// Returns immediately - the actual switch happens when keyframe is received.
func (pb *PersistentBroadcaster) RequestSourceSwitch(sourceID int) {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	if sourceID == 0 {
		pb.activeSourceSet = false
		pb.pendingSourceSwitch = false
		log.Debug().Str("baby_uid", pb.babyUID).Msg("Active source filtering disabled")
		return
	}

	// If already on this source, nothing to do
	if pb.activeSourceSet && pb.activeSourceID == sourceID {
		pb.pendingSourceSwitch = false
		return
	}

	// If no active source yet, set immediately (first source)
	if !pb.activeSourceSet {
		pb.activeSourceID = sourceID
		pb.headerSource = sourceID
		pb.activeSourceSet = true
		pb.keyframeReceived = false
		log.Info().Str("baby_uid", pb.babyUID).Int("source_id", sourceID).Msg("Initial active source set")
		return
	}

	// Request switch - will complete when keyframe received from new source
	pb.pendingSourceID = sourceID
	pb.pendingSourceSwitch = true

	log.Info().
		Str("baby_uid", pb.babyUID).
		Int("current_source", pb.activeSourceID).
		Int("pending_source", sourceID).
		Msg("Source switch requested, waiting for keyframe")
}

// SetStallConfig configures stall detection. Call this before streaming starts.
// If config is nil, stall detection is disabled.
func (pb *PersistentBroadcaster) SetStallConfig(config *StallConfig) {
	// Serialize all stall checker start/stop operations
	pb.stallMu.Lock()
	defer pb.stallMu.Unlock()

	// Stop existing stall checker if running
	if pb.stallCheckStop != nil {
		close(pb.stallCheckStop)
		pb.stallCheckStop = nil
		pb.stallCheckWg.Wait()
	}

	pb.mu.Lock()
	if pb.closed {
		pb.mu.Unlock()
		return
	}
	pb.stallConfig = config
	pb.watchingSince = time.Now()
	pb.lastVideo = time.Time{}
	pb.stallDetected = false
	pb.mu.Unlock()

	// Start stall checker if configured
	if config != nil && config.Callback != nil && config.Threshold > 0 {
		pb.stallCheckStop = make(chan struct{})
		pb.stallCheckWg.Add(1)
		go pb.stallCheckerLoop(pb.stallCheckStop) // Pass channel to avoid race
	}
}

// stallCheckerLoop periodically checks for stalls
// stopChan is passed as parameter to avoid race conditions on the struct field
func (pb *PersistentBroadcaster) stallCheckerLoop(stopChan <-chan struct{}) {
	defer pb.stallCheckWg.Done()

	// Check every 1 second
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stopChan:
			return
		case <-ticker.C:
			pb.checkForStall()
		}
	}
}

// Start the clock even for a publisher which never sends its first keyframe.
func (pb *PersistentBroadcaster) checkForStall() {
	pb.mu.Lock()
	cfg := pb.stallConfig
	since := pb.lastVideo
	if since.IsZero() {
		since = pb.watchingSince
	}
	if cfg == nil || cfg.Callback == nil || pb.stallDetected || time.Since(since) < cfg.Threshold {
		pb.mu.Unlock()
		return
	}
	pb.stallDetected = true
	pb.keyframeReceived = false
	source := pb.activeSourceID
	if !pb.activeSourceSet {
		source = pb.lastSourceID
	}
	if source == cfg.PreferredSourceID && cfg.FallbackSourceID != 0 {
		pb.pendingSourceID = cfg.FallbackSourceID
		pb.pendingSourceSwitch = true
	}
	if cfg.OnHealth != nil {
		cfg.OnHealth(source, false)
	}
	pb.mu.Unlock()

	log.Warn().Str("baby_uid", pb.babyUID).Int("source_id", source).Dur("gap", time.Since(since)).Msg("Video stalled")
	cfg.Callback(source)
}

// HasRecentVideo reports actual output, independent of open RTMP sockets.
func (pb *PersistentBroadcaster) HasRecentVideo(source int, within time.Duration) bool {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return !pb.closed && !pb.stallDetected && pb.activeSourceID == source &&
		!pb.lastVideo.IsZero() && time.Since(pb.lastVideo) < within
}

// Subscribe creates a new subscription to receive packets
func (pb *PersistentBroadcaster) Subscribe() *Subscription {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	if pb.closed {
		return nil
	}

	sub := &Subscription{
		pktChan:     make(chan av.Packet, 500), // Larger buffer to handle bursts after camera stalls
		broadcaster: pb,
	}

	pb.subscribers[sub] = struct{}{}

	// Send stored header packets to new subscriber
	for _, hdr := range pb.headers[pb.headerSource] {
		select {
		case sub.pktChan <- hdr:
		default:
			// Buffer full, skip (shouldn't happen for headers)
		}
	}

	return sub
}

// Packets returns the channel to receive packets from
func (s *Subscription) Packets() <-chan av.Packet {
	return s.pktChan
}

// Unsubscribe removes this subscription from the broadcaster
func (s *Subscription) Unsubscribe() {
	pb := s.broadcaster
	pb.mu.Lock()
	defer pb.mu.Unlock()
	if _, ok := pb.subscribers[s]; ok {
		delete(pb.subscribers, s)
		close(s.pktChan)
	}
}

// Keep decoder configuration per source. Standby headers often arrive only
// at connection time, minutes before the first switch. Bound reconnect churn.
func (pb *PersistentBroadcaster) storeHeader(pkt av.Packet, source int) {
	if !pb.activeSourceSet {
		pb.headerSource = source
	}
	headers := pb.headers[source]
	for i, h := range headers {
		if h.Type == pkt.Type && pkt.Type != av.H264SPSPPSNALU {
			headers[i] = pkt
			return
		}
	}
	if len(headers) >= 8 {
		headers = headers[1:]
	}
	pb.headers[source] = append(headers, pkt)
}

// Broadcast keeps source selection, decoder headers and the frame that
// follows them in one critical section. Subscriber sends never block.
func (pb *PersistentBroadcaster) Broadcast(pkt av.Packet, sourceID int) {
	pb.mu.Lock()
	defer pb.mu.Unlock()
	if pb.closed {
		return
	}
	if pkt.Type > av.OPUS {
		pb.storeHeader(pkt, sourceID)
		return
	}
	video := pkt.Type == av.H264
	cfg := pb.stallConfig
	preferred := cfg != nil && cfg.PreferredSourceID != 0 && sourceID == cfg.PreferredSourceID
	switched := false
	if pb.activeSourceSet && video && pkt.IsKeyFrame &&
		(preferred || (pb.pendingSourceSwitch && pb.pendingSourceID == sourceID)) {
		switched = sourceID != pb.activeSourceID
		pb.activeSourceID = sourceID
		pb.headerSource = sourceID
		pb.pendingSourceSwitch = false
		pb.pendingSourceID = 0
	}
	if pb.activeSourceSet && sourceID != pb.activeSourceID {
		return
	}
	if video && pkt.IsKeyFrame {
		pb.keyframeReceived = true
	}
	if pb.activeSourceSet && !pb.keyframeReceived {
		return
	}

	// A recovered primary wins over a still-pending cloud request. Audio
	// alone cannot mask a stalled video track or cancel recovery.
	resumed := video && (switched || pb.stallDetected || pb.lastVideo.IsZero())
	if video {
		if preferred {
			pb.pendingSourceSwitch = false
		}
		pb.lastVideo = time.Now()
		pb.stallDetected = false
		if resumed && cfg != nil && cfg.OnHealth != nil {
			cfg.OnHealth(sourceID, true)
		}
	}

	pkt = pb.remapTimestamp(pkt, sourceID)
	if video {
		if step := pkt.Time - pb.lastVideoTimestamp; !resumed && step >= time.Millisecond && step <= time.Second {
			pb.frameInterval = step
		}
		pb.lastVideoTimestamp = pkt.Time
	}
	for sub := range pb.subscribers {
		if resumed && pb.activeSourceSet {
			for _, header := range pb.headers[sourceID] {
				header.Time = pkt.Time
				select {
				case sub.pktChan <- header:
				default:
					pb.droppedPackets++
				}
			}
		}
		select {
		case sub.pktChan <- pkt:
		default:
			pb.droppedPackets++
		}
	}
}

// Called with mu held. A reconnect can reset the timestamp of the same source.
func (pb *PersistentBroadcaster) remapTimestamp(pkt av.Packet, sourceID int) av.Packet {
	if !pb.initialized {
		// First packet ever
		pb.initialized = true
		pb.lastSourceID = sourceID
		pb.lastTimestamp = pkt.Time
		pb.timestampOffset = 0
		return pkt
	}

	if sourceID != pb.lastSourceID || pkt.Time+pb.timestampOffset < pb.lastTimestamp-time.Second {
		// Keep one video frame of separation across independently clocked
		// sources. Audio may have advanced the mux timestamp in between.
		interval := pb.frameInterval
		if interval == 0 {
			interval = 33 * time.Millisecond
		}
		next := max(pb.lastVideoTimestamp+interval, pb.lastTimestamp+time.Millisecond)
		pb.timestampOffset = next - pkt.Time
		pb.lastSourceID = sourceID
	}

	// Apply offset
	remappedPkt := pkt
	remappedPkt.Time = pkt.Time + pb.timestampOffset

	// Ensure monotonic (safety check)
	if remappedPkt.Time <= pb.lastTimestamp {
		remappedPkt.Time = pb.lastTimestamp + time.Millisecond
	}

	pb.lastTimestamp = remappedPkt.Time
	return remappedPkt
}

// Close shuts down the broadcaster and closes all subscriber channels
func (pb *PersistentBroadcaster) Close() {
	// Stop stall checker first (serialize with SetStallConfig)
	pb.stallMu.Lock()
	if pb.stallCheckStop != nil {
		close(pb.stallCheckStop)
		pb.stallCheckStop = nil
		pb.stallCheckWg.Wait()
	}
	defer pb.stallMu.Unlock()

	pb.mu.Lock()
	defer pb.mu.Unlock()

	if pb.closed {
		return
	}
	pb.closed = true

	for sub := range pb.subscribers {
		close(sub.pktChan)
	}
	pb.subscribers = make(map[*Subscription]struct{})
}

// SubscriberCount returns the current number of subscribers
func (pb *PersistentBroadcaster) SubscriberCount() int {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return len(pb.subscribers)
}

// GetBroadcastFunc returns a function that can be used to broadcast packets
// This is useful for adapting to the existing BroadcasterFunc interface
func (pb *PersistentBroadcaster) GetBroadcastFunc(sourceID int) func(pkt av.Packet) {
	return func(pkt av.Packet) {
		pb.Broadcast(pkt, sourceID)
	}
}

// ActiveSourceID returns the current active source ID, or 0 if not set
func (pb *PersistentBroadcaster) ActiveSourceID() int {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	if !pb.activeSourceSet {
		return 0
	}
	return pb.activeSourceID
}

// IsPendingSwitch returns whether a source switch is pending (waiting for keyframe)
func (pb *PersistentBroadcaster) IsPendingSwitch() bool {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return pb.pendingSourceSwitch
}
