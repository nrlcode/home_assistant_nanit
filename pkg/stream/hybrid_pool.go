package stream

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/indiefan/home_assistant_nanit/pkg/baby"
	"github.com/indiefan/home_assistant_nanit/pkg/client"
	"github.com/indiefan/home_assistant_nanit/pkg/rtmpserver"
	"github.com/indiefan/home_assistant_nanit/pkg/utils"
	"github.com/rs/zerolog/log"
)

// Source IDs for hybrid pool
// Local uses rtmpserver.SourceIDLocal (1) to match what the RTMP handler uses
// when the camera publishes directly to the server
const (
	HybridSourceLocal  = rtmpserver.SourceIDLocal
	HybridSourceRemote = 21 // Remote cloud relay (unique ID for remote source)
)

// Recovery configuration
const (
	minLocalRetryInterval = 30 * time.Second // Minimum time between local retry attempts
	initialLocalBackoff   = 10 * time.Second // Initial backoff for failed local retries
	maxLocalBackoff       = 5 * time.Minute  // Maximum backoff for failed local retries
	healthCheckInterval   = 30 * time.Second
)

// HybridStreamPool manages a local stream as primary with remote relay as hot standby.
// This provides true redundancy because local and remote use different network paths.
// When local stalls, it switches to remote using keyframe-aligned switching.
type HybridStreamPool struct {
	babyUID      string
	localURL     string // RTMP URL for local stream
	conn         *client.WebsocketConnection
	stateManager *baby.StateManager
	rtmpServer   *rtmpserver.RTMPServer

	// Remote relay configuration
	authToken     string
	tokenProvider TokenProvider   // Provides fresh tokens on reconnect
	onAuthFailed  func(err error) // Called when auth fails completely
	remoteRelay   *RTMPRelay
	relayStarting bool
	preferRemote  bool
	broadcaster   *rtmpserver.PersistentBroadcaster
	rtmpClient    RTMPClient // Optional synthetic transport; nil uses real dialer

	lifecycle    sync.Mutex
	mu           sync.RWMutex
	started      bool
	remoteActive bool // Whether remote relay is connected
	ctx          context.Context
	cancel       context.CancelFunc
	workersMu    sync.Mutex
	workers      sync.WaitGroup
	stopping     bool

	// Stall detection config
	stallThreshold time.Duration

	// Recovery tracking
	lastLocalRetry     time.Time     // Rate limiting for local retries
	localRetryInFlight bool          // Prevents concurrent requestLocalStream calls
	localRetryBackoff  time.Duration // Current backoff duration for local retries
}

// HybridStreamPoolConfig configuration for HybridStreamPool
type HybridStreamPoolConfig struct {
	BabyUID        string
	LocalURL       string        // RTMP URL for local stream (without slot suffix)
	AuthToken      string        // Initial auth token for remote relay
	TokenProvider  TokenProvider // Optional: provides fresh tokens on reconnect (recommended)
	Conn           *client.WebsocketConnection
	StateManager   *baby.StateManager
	RTMPServer     *rtmpserver.RTMPServer
	StallThreshold time.Duration
	OnAuthFailed   func(err error) // Optional: called when auth fails completely
	PreferRemote   bool            // Start with cloud until the first local keyframe.
	RTMPClient     RTMPClient      // Optional: synthetic transport for tests; nil uses real dialer
}

// NewHybridStreamPool creates a new hybrid stream pool
func NewHybridStreamPool(config HybridStreamPoolConfig) *HybridStreamPool {
	if config.StallThreshold == 0 {
		config.StallThreshold = 3 * time.Second // Default 3 second stall threshold
	}

	return &HybridStreamPool{
		babyUID:        config.BabyUID,
		localURL:       config.LocalURL,
		authToken:      config.AuthToken,
		tokenProvider:  config.TokenProvider,
		onAuthFailed:   config.OnAuthFailed,
		conn:           config.Conn,
		stateManager:   config.StateManager,
		rtmpServer:     config.RTMPServer,
		broadcaster:    config.RTMPServer.GetOrCreatePersistentBroadcaster(config.BabyUID),
		stallThreshold: config.StallThreshold,
		preferRemote:   config.PreferRemote,
		rtmpClient:     config.RTMPClient,
	}
}

func (p *HybridStreamPool) spawn(fn func()) {
	p.workersMu.Lock()
	if p.stopping {
		p.workersMu.Unlock()
		return
	}
	p.workers.Add(1)
	p.workersMu.Unlock()
	go func() {
		defer p.workers.Done()
		fn()
	}()
}

// RequestLocalStream starts one recovery loop per camera. Both inputs can
// reconnect independently without replacing the downstream subscription.
func (p *HybridStreamPool) RequestLocalStream(ctx context.Context) error {
	p.lifecycle.Lock()
	defer p.lifecycle.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	p.workersMu.Lock()
	p.stopping = false
	p.workersMu.Unlock()
	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return nil
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	p.started = true
	p.lastLocalRetry = time.Time{}
	p.localRetryBackoff = 0
	p.relayStarting = false
	p.mu.Unlock()

	p.configureStallDetection()
	p.startRemoteRelay()
	p.spawn(func() { p.runHealthWatchdog(p.ctx) })
	p.spawn(p.tryRequestLocalStream)
	return nil
}

func (p *HybridStreamPool) configureStallDetection() {
	b := p.broadcaster
	initial := HybridSourceLocal
	if p.preferRemote {
		initial = HybridSourceRemote
	}
	b.SetActiveSource(initial)
	b.SetStallConfig(&rtmpserver.StallConfig{
		Threshold:         p.stallThreshold,
		PreferredSourceID: HybridSourceLocal,
		FallbackSourceID:  HybridSourceRemote,
		Callback:          p.onStallDetected,
		OnHealth: func(id int, flowing bool) {
			if !flowing {
				p.stateManager.Update(p.babyUID, *baby.NewState().SetStreamState(baby.StreamState_Unhealthy))
				return
			}
			kind := baby.StreamType_Local
			if id == HybridSourceRemote {
				kind = baby.StreamType_Remote
			}
			p.stateManager.Update(p.babyUID, *baby.NewState().SetStreamType(kind).SetStreamState(baby.StreamState_Alive))
			log.Info().Str("baby_uid", p.babyUID).Int("source_id", id).Msg("Video flowing")
		},
	})
}

func (p *HybridStreamPool) onStallDetected(_ int) {
	// Source selection is armed by the broadcaster before this callback.
	// Always retry local, even if the relay worker is alive but has no video.
	p.spawn(p.tryRequestLocalStream)
}

// startRemoteRelay starts the remote relay as hot standby
func (p *HybridStreamPool) startRemoteRelay() {
	p.mu.Lock()

	// Check if pool has been stopped
	if !p.started {
		p.mu.Unlock()
		log.Debug().Str("baby_uid", p.babyUID).Msg("Pool stopped, skipping remote relay start")
		return
	}

	if p.relayStarting || (p.remoteRelay != nil && p.remoteRelay.IsRunning()) {
		p.mu.Unlock()
		return
	}
	p.relayStarting = true
	broadcasterAdapter := NewBroadcasterAdapter(p.broadcaster.GetBroadcastFunc(HybridSourceRemote))

	rtmpClient := p.rtmpClient
	if rtmpClient == nil {
		rtmpClient = NewRealRTMPClient()
	}
	relay := NewRemoteRelay(RemoteRelayConfig{
		BabyUID:          p.babyUID,
		AuthToken:        p.authToken,
		TokenProvider:    p.tokenProvider,
		PacketReceiver:   broadcasterAdapter,
		RTMPClient:       rtmpClient,
		ReconnectEnabled: true,
		OnConnected: func() {
			p.mu.Lock()
			p.remoteActive = true
			p.mu.Unlock()
			log.Info().Str("baby_uid", p.babyUID).Msg("Remote relay connected")
		},
		OnDisconnected: func() {
			p.mu.Lock()
			p.remoteActive = false
			p.mu.Unlock()
		},
		OnAuthFailed: func(err error) {
			log.Error().
				Err(err).
				Str("baby_uid", p.babyUID).
				Msg("Remote relay authentication failed - manual re-authentication may be required")
			if p.onAuthFailed != nil {
				p.onAuthFailed(err)
			}
		},
	})

	p.remoteRelay = relay
	ctx := p.ctx
	p.mu.Unlock()

	log.Info().Str("baby_uid", p.babyUID).Msg("Starting remote relay as hot standby")

	p.spawn(func() {
		err := relay.Start(ctx)
		p.mu.Lock()
		p.relayStarting = false
		p.mu.Unlock()
		if err != nil && ctx.Err() == nil {
			log.Warn().Err(err).Str("baby_uid", p.babyUID).Msg("Remote relay stopped unexpectedly")
		}
	})
}

// requestLocalStream requests the local stream from the camera
func (p *HybridStreamPool) requestLocalStream() error {
	if p.conn == nil {
		return errors.New("no websocket connection for local stream")
	}

	log.Info().
		Str("baby_uid", p.babyUID).
		Msg("Requesting local stream")

	awaitResponse := p.conn.SendRequestContext(p.ctx, client.RequestType_PUT_STREAMING, &client.Request{
		Streaming: &client.Streaming{
			Id:       client.StreamIdentifier(client.StreamIdentifier_MOBILE).Enum(),
			RtmpUrl:  utils.ConstRefStr(p.localURL),
			Status:   client.Streaming_Status(client.Streaming_STARTED).Enum(),
			Attempts: utils.ConstRefInt32(1),
		},
	})

	_, err := awaitResponse(30 * time.Second)
	// Acknowledgement only means the camera accepted the command. The
	// broadcaster alone can report recovery once the video actually arrives.
	return err
}

// IsLocalActive requires recent local video, not a connection or a request ACK.
func (p *HybridStreamPool) IsLocalActive() bool {
	return p.broadcaster != nil && p.broadcaster.HasRecentVideo(HybridSourceLocal, p.stallThreshold)
}

// tryRequestLocalStream attempts to request a local stream with rate limiting and backoff
// This prevents spamming the camera/API when local stream is unavailable
func (p *HybridStreamPool) tryRequestLocalStream() {
	if p.IsLocalActive() {
		p.mu.Lock()
		p.localRetryBackoff = 0
		p.mu.Unlock()
		return
	}
	p.mu.Lock()
	if !p.started || p.ctx.Err() != nil || p.localRetryInFlight ||
		time.Since(p.lastLocalRetry) < max(minLocalRetryInterval, p.localRetryBackoff) {
		p.mu.Unlock()
		return
	}
	p.localRetryInFlight = true
	p.lastLocalRetry = time.Now()
	p.mu.Unlock()

	err := p.requestLocalStream()

	p.mu.Lock()
	defer p.mu.Unlock()
	p.localRetryInFlight = false
	if err == nil {
		p.localRetryBackoff = 0
		return
	}
	if p.ctx.Err() != nil {
		return
	}
	if p.localRetryBackoff == 0 {
		p.localRetryBackoff = initialLocalBackoff
	} else {
		p.localRetryBackoff = min(maxLocalBackoff, p.localRetryBackoff+p.localRetryBackoff/2)
	}
	log.Warn().Err(err).Str("baby_uid", p.babyUID).Dur("backoff", max(minLocalRetryInterval, p.localRetryBackoff)).Msg("Local stream request failed, will retry")
}

// A stall fires only once. Keep retrying while local video is missing, even
// when the cloud stream is working or both sockets appear connected.
func (p *HybridStreamPool) runHealthWatchdog(ctx context.Context) {
	ticker := time.NewTicker(healthCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.startRemoteRelay()
			p.tryRequestLocalStream()
		}
	}
}

// WaitForPublisher implements LocalStreamer interface
func (p *HybridStreamPool) WaitForPublisher(ctx context.Context, timeout time.Duration) error {
	return p.rtmpServer.WaitForPublisher(p.babyUID, timeout)
}

// StopLocalStream stops both local and remote streams
func (p *HybridStreamPool) StopLocalStream(ctx context.Context) error {
	p.lifecycle.Lock()
	defer p.lifecycle.Unlock()
	p.workersMu.Lock()
	p.stopping = true
	p.workersMu.Unlock()
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return nil
	}
	p.started = false
	if p.cancel != nil {
		p.cancel()
	}
	remoteRelay := p.remoteRelay
	p.remoteRelay = nil
	p.mu.Unlock()

	if p.broadcaster != nil {
		p.broadcaster.SetStallConfig(nil)
	}
	if remoteRelay != nil {
		_ = remoteRelay.Stop()
	}
	p.workers.Wait()
	p.mu.Lock()
	p.remoteActive = false
	p.mu.Unlock()
	p.stateManager.Update(p.babyUID, *baby.NewState().SetStreamType(baby.StreamType_None).SetStreamState(baby.StreamState_Unhealthy))

	// Stop local stream
	if p.conn != nil {
		p.conn.SendRequest(client.RequestType_PUT_STREAMING, &client.Request{
			Streaming: &client.Streaming{
				Id:       client.StreamIdentifier(client.StreamIdentifier_MOBILE).Enum(),
				RtmpUrl:  utils.ConstRefStr(p.localURL),
				Status:   client.Streaming_Status(client.Streaming_STOPPED).Enum(),
				Attempts: utils.ConstRefInt32(1),
			},
		})
	}

	log.Info().Str("baby_uid", p.babyUID).Msg("Hybrid stream pool stopped")
	return nil
}

// GetActiveSource returns the source actually selected by the broadcaster.
func (p *HybridStreamPool) GetActiveSource() int {
	if p.broadcaster == nil {
		return 0
	}
	return p.broadcaster.ActiveSourceID()
}

// IsRemoteActive returns whether remote relay is connected
func (p *HybridStreamPool) IsRemoteActive() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.remoteActive
}
