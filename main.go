package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

const (
	httpAddr      = ":3008"
	wsAddr        = ":4008"
	eslHost       = "127.0.0.1"
	eslPort       = "8021"
	eslPassword   = "ClueCon"
	tmpDir        = "/tmp"
	wavFlush      = 200 * time.Millisecond // flush bot audio to WAV every 200ms
	audioTick     = 20 * time.Millisecond  // send user audio every 20ms (fixes jitter)
	silenceThresh = 150 * time.Millisecond // inject silence after this gap
)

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
