package main

import (
	"encoding/json"
	"net/http"
	"runtime"
	"sync/atomic"
	"time"
)

var (
	globalStartTime     = time.Now()
	globalCallsAccepted atomic.Int64
	globalPacketsSent   atomic.Int64
	globalUserDrops     atomic.Int64
	globalBotDrops      atomic.Int64
)

// handleMetrics returns operational stats as JSON.
// GET /metrics — safe to call frequently; ReadMemStats briefly pauses the GC.
func handleMetrics(w http.ResponseWriter, r *http.Request) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	var active int
	sessions.Range(func(_, _ any) bool {
		active++
		return true
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"active_sessions":           active,
		"goroutines":                runtime.NumGoroutine(),
		"heap_alloc_mb":             ms.HeapAlloc >> 20,
		"heap_sys_mb":               ms.HeapSys >> 20,
		"uptime_s":                  int(time.Since(globalStartTime).Seconds()),
		"total_calls_accepted":      globalCallsAccepted.Load(),
		"total_packets_sent":        globalPacketsSent.Load(),
		"total_user_frames_dropped": globalUserDrops.Load(),
		"total_bot_frames_dropped":  globalBotDrops.Load(),
	})
}
