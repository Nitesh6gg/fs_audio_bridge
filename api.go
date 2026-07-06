package main

import (
	"encoding/json"
	"log"
	"net/http"
)

// POST /register — Lua calls this before starting uuid_audio_stream.
// Body: {"uuid":"...", "botWssUrl":"wss://...", "accountSid":"..."}
func handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		UUID       string `json:"uuid"`
		BotWSSURL  string `json:"botWssUrl"`
		AccountSID string `json:"accountSid"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.UUID == "" || req.BotWSSURL == "" {
		http.Error(w, "uuid and botWssUrl are required", http.StatusBadRequest)
		return
	}

	s := newSession(req.UUID, req.BotWSSURL, req.AccountSID)
	sessions.Store(req.UUID, s)
	globalCallsAccepted.Add(1)
	log.Printf("[register] uuid=%s url=%s", req.UUID, req.BotWSSURL)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// POST /stop — Lua calls this to tear down a session early.
// Body: {"uuid":"..."}
func handleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		UUID string `json:"uuid"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if v, ok := sessions.Load(req.UUID); ok {
		go v.(*Session).stop()
	}
	w.WriteHeader(http.StatusOK)
}

// GET /status — returns active session count and UUIDs.
func handleStatus(w http.ResponseWriter, r *http.Request) {
	var uuids []string
	sessions.Range(func(k, _ any) bool {
		uuids = append(uuids, k.(string))
		return true
	})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"active": len(uuids),
		"uuids":  uuids,
	})
}

// handleFSConnection upgrades an incoming HTTP connection to WebSocket
// and hands it to the registered session for the call UUID.
// mod_audio_stream sends a JSON metadata frame first containing the UUID.
func handleFSConnection(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[ws] upgrade error: %v", err)
		return
	}

	// mod_audio_stream sends raw binary PCM16 immediately — no JSON handshake.
	// UUID is passed as a URL query parameter (?uuid=...) by the Lua script.
	uuid := r.URL.Query().Get("uuid")
	if uuid == "" {
		// Fallback: try reading a JSON metadata frame (other clients may send one).
		_, data, err := conn.ReadMessage()
		if err != nil {
			log.Printf("[ws] read metadata: %v", err)
			conn.Close()
			return
		}
		var meta map[string]any
		if err := json.Unmarshal(data, &meta); err != nil {
			log.Printf("[ws] metadata parse error: %v — raw: %s", err, string(data))
			conn.Close()
			return
		}
		uuid = stringField(meta, "uuid", "sessionId", "call_uuid", "callId")
	}
	if uuid == "" {
		log.Printf("[ws] no uuid in URL or metadata")
		conn.Close()
		return
	}

	v, ok := sessions.Load(uuid)
	if !ok {
		log.Printf("[ws] no registered session for uuid=%s", uuid)
		conn.Close()
		return
	}

	s := v.(*Session)
	if err := s.start(conn); err != nil {
		log.Printf("[ws] session start error for %s: %v", uuid, err)
		conn.Close()
	}
}

// stringField returns the first non-empty string value found under any of the given keys.
func stringField(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}
