# fs_audio_bridge

A Go binary that sits between FreeSWITCH and the Dograh AI backend on the same server. It translates audio in both directions so the AI agent can hear the caller and the caller can hear the AI agent.

---

## The Problem It Solves

FreeSWITCH and the Dograh backend speak completely different "languages" for audio:

| | FreeSWITCH | Dograh Backend |
|---|---|---|
| Audio format | Binary PCM16 (raw samples) | Twilio-protocol JSON with base64 mulaw |
| Direction | Streams binary over WebSocket | Sends/receives JSON events |
| Playback | Plays WAV files via `session:execute("playback")` | Sends `media` events with audio payload |

There is no direct way to wire these together. `fs_audio_bridge` is the translator in the middle.

---

## Big Picture — What Happens on Every Call

```
CALLER
  │  (voice, RTP audio)
  ▼
FreeSWITCH
  │  mod_audio_stream (PCM16 binary frames, every 20ms)
  ▼
fs_audio_bridge  ◄──────────────────────────────────────┐
  │  (Twilio JSON + base64 mulaw, every 20ms)            │
  ▼                                                      │
Dograh Backend (AI)  ──── bot audio (Twilio JSON) ──────┘
  │
  │  (bot audio decoded → WAV files written to /dev/shm/)
  ▼
FreeSWITCH Lua script
  │  polls for WAV files, plays each one
  ▼
CALLER hears the AI agent
```

---

## How a Call Flows Step by Step

### Step 1 — Call arrives, Lua script starts

When a call comes in, FreeSWITCH runs `ai_voice_agent.lua`. The Lua script:

1. Answers the call
2. Sends the caller's number to the Dograh backend (`POST /api/v1/telephony/go2market/inbound`)
3. Backend responds with a WebSocket URL for this specific call's AI session
4. Lua **registers** this call with the bridge (`POST http://127.0.0.1:3008/register`)
   - Tells the bridge: "call UUID is X, connect to backend at ws://..."
5. Lua starts `mod_audio_stream` pointing at `ws://127.0.0.1:4008/?uuid=X`
6. Lua enters a loop: poll for WAV files → play them → repeat

### Step 2 — mod_audio_stream connects to the bridge

FreeSWITCH's `mod_audio_stream` module opens a WebSocket connection to port `4008`. The bridge:

1. Reads the call UUID from the URL query parameter (`?uuid=X`)
2. Looks up the registered session for that UUID
3. Hands off the connection to that session

### Step 3 — Bridge connects to the backend

The session dials the backend WebSocket URL it got during registration:
```
ws://192.168.26.131:8000/api/v1/telephony/ws/<org>/<workflow>/<run_id>
```

It sends a Twilio-compatible handshake:
```json
{ "event": "connected", "protocol": "Call", "version": "1.0" }
{ "event": "start", "streamSid": "FS_<uuid>", "start": { "mediaFormat": { "encoding": "audio/x-mulaw", "sampleRate": 8000 } } }
```

The backend now thinks it's talking to a Twilio stream.

### Step 4 — Audio flows in both directions (4 goroutines run in parallel)

```
┌─────────────────────────────────────────────────────┐
│                   Session Goroutines                │
│                                                     │
│  readFS()        — reads PCM16 from FreeSWITCH      │
│  tickUserAudio() — every 20ms: PCM16→mulaw→JSON     │
│                    → sends to backend               │
│                                                     │
│  readBot()       — reads JSON events from backend   │
│  tickBotWAV()    — every 200ms: mulaw→PCM16→WAV     │
│                    → writes to /tmp/                │
└─────────────────────────────────────────────────────┘
```

#### User audio (caller → AI)

- `readFS()` receives raw PCM16 binary frames from mod_audio_stream and puts them in a buffer
- `tickUserAudio()` fires every **20ms** (a fixed ticker, not size-based):
  - If buffer has audio: convert PCM16 → mulaw → base64 → Twilio media JSON → send to backend
  - If buffer is empty OR bot is speaking: send 20ms of silence instead
  - **Always sends exactly one packet per 20ms** — this is what prevents jitter spikes

Why send silence instead of nothing? Because the backend's speech detection needs a continuous, steady stream. A gap in the stream looks like a network problem. Silence looks like a quiet caller — which is correct.

#### Bot audio (AI → caller)

- `readBot()` receives Twilio JSON events from the backend:
  - `media` event: extract base64 mulaw payload → append to bot audio buffer, set mic muted
  - `clear` event: bot finished speaking → unmute mic
- `tickBotWAV()` fires every **200ms**:
  - Takes whatever bot audio accumulated → convert mulaw → PCM16 → write as WAV file
  - File name: `/dev/shm/bot_<uuid>_0.wav`, `/dev/shm/bot_<uuid>_1.wav`, ...
- The Lua script polls for these WAV files every 50ms and plays each one via `session:execute("playback", path)`

### Step 5 — Call ends

When the caller hangs up:
1. mod_audio_stream closes its WebSocket → `readFS()` detects the disconnect → calls `stop()`
2. Bridge sends `{ "event": "stop" }` to the backend
3. Both WebSocket connections close
4. Remaining WAV files in `/dev/shm/` are cleaned up
5. ESL hangup is sent to FreeSWITCH (`uuid_kill`) to ensure the channel is released

---

## Audio Format Conversions

```
FreeSWITCH side          Bridge converts          Backend side
─────────────────────────────────────────────────────────────
PCM16LE, 8kHz, mono  →  G.711 mu-law, 8kHz  →  base64 JSON
(2 bytes per sample)     (1 byte per sample)     (Twilio protocol)

base64 JSON          →  G.711 mu-law         →  PCM16LE WAV file
(Twilio protocol)        (1 byte per sample)     (played by FreeSWITCH)
```

**PCM16** = raw audio samples, 16 bits each, 8000 per second = 16,000 bytes/sec  
**Mu-law** = compressed telephony format (G.711), half the size, used by Twilio  
**WAV** = standard audio file with a 44-byte header, natively supported by FreeSWITCH playback

---

## Ports and Endpoints

| Port | Protocol | Purpose |
|------|----------|---------|
| 3008 | HTTP | Control API — Lua calls this |
| 4008 | WebSocket | mod_audio_stream connects here |

### HTTP API (port 3008)

**`POST /register`**  
Called by Lua before starting `uuid_audio_stream`. Tells the bridge about the call.
```json
{ "uuid": "...", "botWssUrl": "ws://192.168.26.131:8000/...", "accountSid": "12211" }
```

**`POST /stop`**  
Called by Lua when the call ends. Tears down the session gracefully.
```json
{ "uuid": "..." }
```

**`GET /status`**  
Returns how many sessions are active. Useful for monitoring.
```json
{ "active": 3, "uuids": ["uuid1", "uuid2", "uuid3"] }
```

---

## Timing Constants

| Constant | Value | Why |
|----------|-------|-----|
| `audioTick` | 20ms | Matches the RTP packet interval (one packet per 20ms at 8kHz) |
| `wavFlush` | 200ms | Balances latency vs file I/O overhead (10 RTP packets per WAV) |
| `silence` | 160 bytes | Exactly 20ms of mu-law silence (160 samples × 1 byte each) |

---

## Configuration (Environment Variables)

Every setting has a sensible default, so the bridge runs with **zero configuration**.
Override any of these via environment variables — no recompile needed.

| Variable | Default | Purpose |
|----------|---------|---------|
| `BRIDGE_HTTP_ADDR` | `:3008` | Control API listen address |
| `BRIDGE_WS_ADDR` | `:4008` | mod_audio_stream WebSocket listen address |
| `BRIDGE_ESL_HOST` | `127.0.0.1` | FreeSWITCH ESL host |
| `BRIDGE_ESL_PORT` | `8021` | FreeSWITCH ESL port |
| `BRIDGE_ESL_PASSWORD` | `ClueCon` | FreeSWITCH ESL password |
| `BRIDGE_TMP_DIR` | `/dev/shm` | Where bot WAV files are written (RAM-backed by default) |
| `BRIDGE_WAV_FLUSH_MS` | `200` | Bot-audio → WAV flush interval (ms) |
| `BRIDGE_AUDIO_TICK_MS` | `20` | User-audio → backend send interval (ms) |
| `BRIDGE_SILENCE_THRESH_MS` | `150` | Silence-injection gap threshold (ms) |

> **`BRIDGE_TMP_DIR` must match the Lua `WAV_DIR`.** The bridge writes bot WAV
> files here and the Lua script reads them from the same path. Because the
> bridge and FreeSWITCH run on the same host, `/dev/shm` (a RAM disk) is shared
> between them — no disk I/O, faster than `/tmp`. If you change one, change both.

---

## Performance & Low-Latency Design

The bridge is built to stay cheap and steady even at high call concurrency. The
media hot path (`tickUserAudio`) runs **50 times per second per call**, so every
allocation there multiplies fast. These are the optimizations that keep it lean:

**1. No `json.Marshal` on the hot path.**
The Twilio `media` event is assembled by appending pre-built byte fragments plus
the sequence number and base64 payload (`buildMediaFrame`), instead of building a
`map[string]any` and reflecting over it every tick. This removes the single most
expensive per-tick cost. The JSON is byte-for-byte equivalent in field values
(key order differs, which JSON parsers don't care about).

**2. Zero steady-state allocations.**
Each session reuses three buffers across ticks:
- `frame` — the outbound JSON frame
- `mulawScratch` — the PCM16→mu-law conversion output
- `userBuf` ↔ `spareBuf` — double-buffered so `readFS` can keep appending while
  the tick reads the previous buffer, with no reallocation

Fewer allocations means less garbage-collector work, which means fewer GC pauses
— and GC pauses are exactly what show up as audio jitter.

**3. Table-driven mu-law conversion.**
`mulawEncodeTable` (64KB) and `mulawDecodeTable` are precomputed once at startup,
so each sample conversion is a single array lookup instead of a branchy
arithmetic loop.

**4. `TCP_NODELAY` on the backend socket.**
Nagle's algorithm is disabled so our small 20ms frames are sent immediately
rather than being coalesced (Go defaults this on; the bridge sets it explicitly).

**5. Bounded buffers.**
`userBuf` is capped at ~2s of audio and `botBuf` at ~10s. If a downstream stall
ever lets a buffer overflow, the stale backlog is dropped — a single stuck call
can never balloon memory and take down the host.

**6. RAM-backed WAV files.**
Bot audio is written to `/dev/shm` (a `tmpfs` RAM disk) by default instead of
`/tmp`, removing physical disk I/O from the playback path.

### What this does *not* fix

The ~200ms bot-response latency comes from the **WAV-file + Lua-polling playback
design** (`wavFlush` buffering + `WAV_POLL_MS` polling), which exists because
`mod_audio_stream` is one-way and cannot play audio back over the WebSocket.
The optimizations above improve **CPU headroom and audio steadiness under
concurrency** — they do not shorten the bot's reply delay. Removing that delay
would require a FreeSWITCH module that supports inbound audio playback.

---

## File Structure

```
fs_audio_bridge/
├── main.go          — starts HTTP and WebSocket servers, handles shutdown
├── api.go           — /register, /stop, /status handlers + WebSocket upgrade
├── session.go       — per-call state, 4 goroutines, audio pipeline
├── audio.go         — PCM16↔mulaw conversion, WAV file writer
├── esl.go           — FreeSWITCH ESL client for uuid_kill on hangup
├── ai_voice_agent.lua — Lua dialplan script that drives everything
├── go.mod           — Go module definition
└── go.sum           — dependency checksums
```

---

## Build and Run

```bash
# On the FreeSWITCH server
cd /usr/local/freeswitch/scripts/fs_audio_bridge

# First time only — fetch dependencies
go mod tidy

# Build
go build -o fs_audio_bridge .

# Run (keep alive with nohup or systemd)
./fs_audio_bridge &

# Check it is running
curl http://127.0.0.1:3008/status
# → {"active":0,"uuids":null}
```

---

## Why Go Instead of Node.js

The original proxy was written in Node.js (`proxy_VA.js`). Go was chosen because:

- **Single binary** — no Node.js runtime to install on the FreeSWITCH server
- **Goroutines** — each call gets 4 lightweight goroutines; Go handles thousands concurrently
- **No GC pauses** — Go's garbage collector is designed for low-latency servers; Node.js GC can cause millisecond pauses that show up as jitter
- **Fixed-interval ticker** — Go's `time.NewTicker` is precise; the old Node.js `setInterval` drifted under load, causing the 800-byte size-based flush that created audio jitter

---

## Common Issues

**Bridge register response is empty**  
The bridge is not running. Start it: `./fs_audio_bridge &`

**`invalid websocket uri` in FreeSWITCH logs**  
The WebSocket URL must have a path starting with `/`. Use `ws://127.0.0.1:4008/?uuid=X` not `ws://127.0.0.1:4008?uuid=X`.

**`connection error` immediately after uuid_audio_stream**  
The UUID was not registered before `uuid_audio_stream` started, so the bridge closed the connection (no session found). Check that `/register` returned `{"status":"ok"}` in the Lua logs.

**Bot audio plays but sounds choppy**  
The WAV flush interval (`wavFlush = 200ms`) or Lua poll interval (`WAV_POLL_MS = 50`) may need tuning for your server's I/O speed.
