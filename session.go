package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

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
	botBuf      []byte // mulaw accumulator — flushed every wavFlush to a WAV file
	lastFSAudio time.Time

	playFile atomic.Int32 // WAV file counter: bot_<uuid>_0.wav, bot_<uuid>_1.wav, ...
	seqNum   atomic.Int64 // Twilio protocol sequence number

	botWriteMu sync.Mutex // serialises all writes to botConn
	closeOnce  sync.Once
	stopCh     chan struct{}
	wg         sync.WaitGroup
}

func newSession(uuid, botWSSURL, accountSID string) *Session {
	return &Session{
		UUID:        uuid,
		BotWSSURL:   botWSSURL,
		AccountSID:  accountSID,
		StreamSID:   "FS_" + uuid,
		micEnabled:  true,
		lastFSAudio: time.Now(),
		stopCh:      make(chan struct{}),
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
func (s *Session) tickUserAudio() {
	defer s.wg.Done()
	ticker := time.NewTicker(audioTick)
	defer ticker.Stop()

	silence := makeSilence(160) // 20ms of mulaw silence at 8kHz

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.mu.Lock()
			micOn := s.micEnabled
			buf := s.userBuf
			s.userBuf = nil
			s.mu.Unlock()

			var mulaw []byte
			if micOn && len(buf) > 0 {
				mulaw = pcm16ToMulaw(buf)
			} else {
				// Either the bot is speaking, or the mic is on but no audio
				// arrived this tick. Send 20ms of silence so the backend gets
				// exactly one packet every tick — a steady 20ms cadence with no
				// skipped beats (which is what caused the jitter spikes).
				mulaw = silence
			}

			seq := s.seqNum.Add(1)
			msg, _ := json.Marshal(map[string]any{
				"event":          "media",
				"sequenceNumber": fmt.Sprintf("%d", seq),
				"streamSid":      s.StreamSID,
				"media": map[string]any{
					"track":     "inbound",
					"chunk":     fmt.Sprintf("%d", seq),
					"timestamp": fmt.Sprintf("%d", time.Now().UnixMilli()),
					"payload":   base64.StdEncoding.EncodeToString(mulaw),
				},
			})
			s.writeBotText(msg)
		}
	}
}

// tickBotWAV flushes bot audio to a WAV file every 200ms for Lua to play.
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
			s.botBuf = nil
			s.mu.Unlock()

			if len(buf) == 0 {
				continue
			}

			idx := s.playFile.Add(1) - 1
			path := fmt.Sprintf("%s/bot_%s_%d.wav", tmpDir, s.UUID, idx)
			pcm := mulawToPCM16(buf)
			if err := writePCMWAV(path, pcm); err != nil {
				log.Printf("[%s] WAV write error: %v", s.UUID, err)
			}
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
