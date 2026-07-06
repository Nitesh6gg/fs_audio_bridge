package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// Safety caps so a stalled backend or FreeSWITCH can never grow a buffer
// without bound. Well above normal drain sizes — only hit if a tick stalls.
const (
	maxUserBuf = 32000 // ~2s of PCM16 at 8kHz (16000 B/s)
	maxBotBuf  = 80000 // ~10s of mu-law at 8kHz (8000 B/s)
)

// tickBufs holds the per-goroutine scratch buffers for tickUserAudio.
// Pooled so sessions donate their grown buffers to new sessions on teardown,
// eliminating the ramp-up allocation cost for every new call under high churn.
type tickBufs struct {
	frame        []byte
	mulawScratch []byte
}

var tickBufPool = sync.Pool{
	New: func() any { return new(tickBufs) },
}

// Session holds all state for one active call.
type Session struct {
	UUID       string
	BotWSSURL  string
	AccountSID string
	StreamSID  string

	fsConn  *websocket.Conn
	botConn *websocket.Conn

	mu          sync.Mutex
	micEnabled  bool   // true = forward user audio; false = bot is speaking, inject silence
	userBuf     []byte // PCM16LE accumulator — flushed every audioTick
	spareBuf    []byte // double-buffer partner for userBuf (avoids realloc churn)
	botBuf      []byte // mulaw accumulator — flushed every wavFlush to a WAV file
	spareBotBuf []byte // double-buffer partner for botBuf (same pattern as spareBuf)
	lastFSAudio time.Time

	// Pre-built JSON fragments for the outbound media frame. Assembling the
	// frame by appending these + the counter + payload avoids a map alloc and
	// reflection-based json.Marshal on the 20ms hot path.
	mediaPrefix []byte // {"event":"media","sequenceNumber":"
	mediaMid1   []byte // ","streamSid":"<sid>","media":{"track":"inbound","chunk":"
	mediaMid2   []byte // ","timestamp":"
	mediaMid3   []byte // ","payload":"
	mediaSuffix []byte // "}}

	playFile atomic.Int32 // WAV file counter: bot_<uuid>_0.wav, bot_<uuid>_1.wav, ...
	seqNum   atomic.Int64 // Twilio protocol sequence number

	botWriteMu sync.Mutex // serialises all writes to botConn
	closeOnce  sync.Once
	stopCh     chan struct{}
	wg         sync.WaitGroup
}

func newSession(uuid, botWSSURL, accountSID string) *Session {
	sid := "FS_" + uuid
	return &Session{
		UUID:        uuid,
		BotWSSURL:   botWSSURL,
		AccountSID:  accountSID,
		StreamSID:   sid,
		micEnabled:  true,
		lastFSAudio: time.Now(),
		stopCh:      make(chan struct{}),

		mediaPrefix: []byte(`{"event":"media","sequenceNumber":"`),
		mediaMid1:   []byte(`","streamSid":"` + sid + `","media":{"track":"inbound","chunk":"`),
		mediaMid2:   []byte(`","timestamp":"`),
		mediaMid3:   []byte(`","payload":"`),
		mediaSuffix: []byte(`"}}`),
	}
}

// start connects to the backend bot and launches the four session goroutines.
func (s *Session) start(fsConn *websocket.Conn) error {
	s.fsConn = fsConn

	botConn, _, err := websocket.DefaultDialer.Dial(s.BotWSSURL, nil)
	if err != nil {
		return fmt.Errorf("dial backend %s: %w", s.BotWSSURL, err)
	}
	s.botConn = botConn

	// Disable Nagle so our small 20ms frames go out immediately rather than
	// being coalesced. Go defaults this on; set it explicitly to guarantee it.
	if tcp, ok := botConn.UnderlyingConn().(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}

	if err := s.sendHandshake(); err != nil {
		botConn.Close()
		return fmt.Errorf("handshake: %w", err)
	}

	s.wg.Add(4)
	go s.readFS()        // FreeSWITCH → userBuf
	go s.readBot()       // backend events → botBuf / micEnabled
	go s.tickUserAudio() // every 20ms: flush userBuf → backend (fixes jitter)
	go s.tickBotWAV()    // every 200ms: flush botBuf → WAV file for Lua

	log.Printf("[%s] session started → %s", s.UUID, s.BotWSSURL)
	return nil
}

// stop is safe to call multiple times and from any goroutine.
func (s *Session) stop() {
	s.closeOnce.Do(func() {
		close(s.stopCh)

		// Send stop event to backend before closing.
		s.botWriteMu.Lock()
		if s.botConn != nil {
			msg, _ := json.Marshal(map[string]any{
				"event":     "stop",
				"streamSid": s.StreamSID,
			})
			_ = s.botConn.WriteMessage(websocket.TextMessage, msg)
			s.botConn.Close()
		}
		s.botWriteMu.Unlock()

		if s.fsConn != nil {
			s.fsConn.Close()
		}

		s.wg.Wait()
		sessions.Delete(s.UUID)

		s.cleanupWAVFiles()
		go eslHangup(s.UUID)

		log.Printf("[%s] session stopped", s.UUID)
	})
}

// sendHandshake sends the Twilio-compatible connected+start events to the backend.
func (s *Session) sendHandshake() error {
	connected, _ := json.Marshal(map[string]any{
		"event":    "connected",
		"protocol": "Call",
		"version":  "1.0",
	})
	if err := s.botConn.WriteMessage(websocket.TextMessage, connected); err != nil {
		return err
	}

	start, _ := json.Marshal(map[string]any{
		"event":          "start",
		"sequenceNumber": "1",
		"streamSid":      s.StreamSID,
		"start": map[string]any{
			"streamSid":  s.StreamSID,
			"callSid":    s.UUID,
			"accountSid": s.AccountSID,
			"mediaFormat": map[string]any{
				"encoding":   "audio/x-mulaw",
				"sampleRate": 8000,
				"channels":   1,
			},
		},
	})
	return s.botConn.WriteMessage(websocket.TextMessage, start)
}

// writeBotText serialises writes to botConn and is a no-op after stop().
func (s *Session) writeBotText(data []byte) {
	s.botWriteMu.Lock()
	defer s.botWriteMu.Unlock()
	select {
	case <-s.stopCh:
		return
	default:
	}
	_ = s.botConn.WriteMessage(websocket.TextMessage, data)
}

// readFS reads binary PCM16LE frames from FreeSWITCH via mod_audio_stream.
func (s *Session) readFS() {
	defer s.wg.Done()
	for {
		msgType, data, err := s.fsConn.ReadMessage()
		if err != nil {
			select {
			case <-s.stopCh:
			default:
				log.Printf("[%s] FS disconnect: %v", s.UUID, err)
				go s.stop()
			}
			return
		}
		if msgType == websocket.BinaryMessage {
			s.mu.Lock()
			if len(s.userBuf)+len(data) > maxUserBuf {
				s.userBuf = s.userBuf[:0]
				globalUserDrops.Add(1)
			}
			s.userBuf = append(s.userBuf, data...)
			s.lastFSAudio = time.Now()
			s.mu.Unlock()
		}
	}
}

// readBot reads Twilio-protocol events from the backend bot.
func (s *Session) readBot() {
	defer s.wg.Done()
	for {
		_, data, err := s.botConn.ReadMessage()
		if err != nil {
			select {
			case <-s.stopCh:
			default:
				log.Printf("[%s] bot disconnect: %v", s.UUID, err)
				go s.stop()
			}
			return
		}

		var evt map[string]any
		if err := json.Unmarshal(data, &evt); err != nil {
			continue
		}

		switch evt["event"] {
		case "media":
			media, _ := evt["media"].(map[string]any)
			if media == nil {
				continue
			}
			payload, _ := media["payload"].(string)
			mulaw, err := base64.StdEncoding.DecodeString(payload)
			if err != nil || len(mulaw) == 0 {
				continue
			}
			s.mu.Lock()
			s.micEnabled = false // bot is speaking; suppress user audio
			if len(s.botBuf)+len(mulaw) > maxBotBuf {
				s.botBuf = s.botBuf[:0]
				globalBotDrops.Add(1)
			}
			s.botBuf = append(s.botBuf, mulaw...)
			s.mu.Unlock()

		case "clear":
			s.mu.Lock()
			s.micEnabled = true
			s.mu.Unlock()
		}
	}
}

// tickUserAudio flushes user audio to the backend every 20ms.
// Time-based flushing (vs the old size-based 800-byte chunks) eliminates jitter.
//
// Scratch buffers (frame, mulawScratch) are borrowed from tickBufPool so they
// are donated back when the goroutine exits — new sessions reuse grown buffers
// from just-ended sessions instead of allocating from scratch.
func (s *Session) tickUserAudio() {
	defer s.wg.Done()
	ticker := time.NewTicker(audioTick)
	defer ticker.Stop()

	silence := makeSilence(160) // 20ms of mulaw silence at 8kHz

	tb := tickBufPool.Get().(*tickBufs)
	defer func() {
		tb.frame = tb.frame[:0]
		tb.mulawScratch = tb.mulawScratch[:0]
		tickBufPool.Put(tb)
	}()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			// Swap userBuf with spareBuf under the lock. We then own `buf`
			// until the next swap (two ticks away), so readFS can keep
			// appending into the fresh userBuf without racing our read.
			s.mu.Lock()
			micOn := s.micEnabled
			buf := s.userBuf
			s.userBuf = s.spareBuf[:0]
			s.spareBuf = buf
			s.mu.Unlock()

			var mulaw []byte
			if micOn && len(buf) > 0 {
				tb.mulawScratch = pcm16ToMulawInto(tb.mulawScratch, buf)
				mulaw = tb.mulawScratch
			} else {
				// Either the bot is speaking, or the mic is on but no audio
				// arrived this tick. Send 20ms of silence so the backend gets
				// exactly one packet every tick — a steady 20ms cadence with no
				// skipped beats (which is what caused the jitter spikes).
				mulaw = silence
			}

			seq := s.seqNum.Add(1)
			tb.frame = s.buildMediaFrame(tb.frame, seq, time.Now().UnixMilli(), mulaw)
			s.writeBotText(tb.frame)
			globalPacketsSent.Add(1)
		}
	}
}

// buildMediaFrame assembles the Twilio media JSON into dst (reusing its
// backing array) instead of marshaling a map. The output is byte-for-byte
// equivalent to the previous json.Marshal in field values; key order differs
// but JSON key order is not significant to the backend parser.
func (s *Session) buildMediaFrame(dst []byte, seq, tsMs int64, mulaw []byte) []byte {
	dst = dst[:0]
	dst = append(dst, s.mediaPrefix...)
	dst = strconv.AppendInt(dst, seq, 10)
	dst = append(dst, s.mediaMid1...)
	dst = strconv.AppendInt(dst, seq, 10)
	dst = append(dst, s.mediaMid2...)
	dst = strconv.AppendInt(dst, tsMs, 10)
	dst = append(dst, s.mediaMid3...)

	// base64-encode the payload straight into dst (no intermediate string).
	need := len(dst) + base64.StdEncoding.EncodedLen(len(mulaw)) + len(s.mediaSuffix)
	if cap(dst) < need {
		grown := make([]byte, len(dst), need+64)
		copy(grown, dst)
		dst = grown
	}
	start := len(dst)
	dst = dst[:start+base64.StdEncoding.EncodedLen(len(mulaw))]
	base64.StdEncoding.Encode(dst[start:], mulaw)
	dst = append(dst, s.mediaSuffix...)
	return dst
}

// tickBotWAV flushes bot audio to a WAV file every 200ms for Lua to play.
// Uses double-buffering (spareBotBuf) and a pooled PCM scratch buffer to
// eliminate the two allocations that previously happened on every non-empty tick.
func (s *Session) tickBotWAV() {
	defer s.wg.Done()
	ticker := time.NewTicker(wavFlush)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.mu.Lock()
			buf := s.botBuf
			s.botBuf = s.spareBotBuf[:0] // nil[:0] is valid; safe on first tick
			s.spareBotBuf = buf
			s.mu.Unlock()

			if len(buf) == 0 {
				continue
			}

			idx := s.playFile.Add(1) - 1
			path := fmt.Sprintf("%s/bot_%s_%d.wav", tmpDir, s.UUID, idx)

			pb := pcmBufPool.Get().(*pcmBuf)
			pb.b = mulawToPCM16Into(pb.b, buf)
			if err := writePCMWAV(path, pb.b); err != nil {
				log.Printf("[%s] WAV write error: %v", s.UUID, err)
			}
			pb.b = pb.b[:0]
			pcmBufPool.Put(pb)
		}
	}
}

func (s *Session) cleanupWAVFiles() {
	pattern := fmt.Sprintf("%s/bot_%s_*.wav", tmpDir, s.UUID)
	matches, _ := filepath.Glob(pattern)
	for _, f := range matches {
		os.Remove(f)
	}
}
