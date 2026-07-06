package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

// Config — all overridable via environment variables. Defaults match the
// previous hardcoded values, so behaviour is identical when nothing is set.
var (
	httpAddr      = envStr("BRIDGE_HTTP_ADDR", ":3008")
	wsAddr        = envStr("BRIDGE_WS_ADDR", ":4008")
	eslHost       = envStr("BRIDGE_ESL_HOST", "127.0.0.1")
	eslPort       = envStr("BRIDGE_ESL_PORT", "8021")
	eslPassword   = envStr("BRIDGE_ESL_PASSWORD", "ClueCon")
	tmpDir        = envStr("BRIDGE_TMP_DIR", "/dev/shm") // RAM-backed by default (no disk I/O)
	wavFlush      = envDurMS("BRIDGE_WAV_FLUSH_MS", 200) // flush bot audio to WAV every 200ms
	audioTick     = envDurMS("BRIDGE_AUDIO_TICK_MS", 20) // send user audio every 20ms (fixes jitter)
	silenceThresh = envDurMS("BRIDGE_SILENCE_THRESH_MS", 150)
)

// envStr returns the env var value for key, or def if unset/empty.
func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// envDurMS returns the env var (an integer number of milliseconds) as a
// time.Duration, or defMS milliseconds if unset/invalid.
func envDurMS(key string, defMS int) time.Duration {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Millisecond
		}
	}
	return time.Duration(defMS) * time.Millisecond
}

var (
	sessions = &sync.Map{} // uuid -> *Session
	upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
)

func main() {
	// HTTP API on port 3008: /register, /stop, /status
	apiMux := http.NewServeMux()
	apiMux.HandleFunc("/register", handleRegister)
	apiMux.HandleFunc("/stop", handleStop)
	apiMux.HandleFunc("/status", handleStatus)
	apiMux.HandleFunc("/metrics", handleMetrics)

	go func() {
		log.Printf("[bridge] HTTP API on %s", httpAddr)
		log.Fatal(http.ListenAndServe(httpAddr, apiMux))
	}()

	// WebSocket on port 4008: mod_audio_stream connects here
	wsMux := http.NewServeMux()
	wsMux.HandleFunc("/", handleFSConnection)

	go func() {
		log.Printf("[bridge] WebSocket on %s", wsAddr)
		log.Fatal(http.ListenAndServe(wsAddr, wsMux))
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("[bridge] shutting down")
}
