-- fs_voice_agent.lua
-- Place on FreeSWITCH server: /usr/share/freeswitch/scripts/fs_voice_agent.lua
-- Dialplan usage:
--   <action application="lua" data="fs_voice_agent.lua"/>

-- ============================================================
-- CONFIG — edit these three values for your setup
-- ============================================================
local BACKEND_INBOUND_URL = "http://192.168.26.131:8000/api/v1/telephony/go2market/inbound"
local ACCOUNT_SID         = "12211"
local BRIDGE_HOST         = "127.0.0.1"  -- fs_audio_bridge runs on same server
-- ============================================================

local BRIDGE_HTTP = string.format("http://%s:3008", BRIDGE_HOST)
local BRIDGE_WS   = string.format("ws://%s:4008",   BRIDGE_HOST)
local WAV_DIR     = "/dev/shm"  -- RAM-backed; must match BRIDGE_TMP_DIR in the bridge
local WAV_POLL_MS = 50  -- check for new WAV files every 50ms

-- ── helpers ──────────────────────────────────────────────────

local function log(level, msg)
    freeswitch.consoleLog(level, "[voice_agent] " .. msg .. "\n")
end

local function http_post(url, body)
    local cmd = string.format(
        "curl -s -m 10 -X POST '%s' -H 'Content-Type: application/json' -d '%s'",
        url, body:gsub("'", "'\\''")
    )
    local handle = io.popen(cmd)
    local result = handle:read("*a")
    handle:close()
    return result or ""
end

local function file_exists(path)
    local f = io.open(path, "r")
    if f then f:close() return true end
    return false
end

-- ── main ─────────────────────────────────────────────────────

local uuid        = session:get_uuid()
local caller      = session:getVariable("caller_id_number") or ""
local destination = session:getVariable("caller_id_name") or session:getVariable("destination_number") or ""

log("INFO", string.format("call start uuid=%s from=%s to=%s", uuid, caller, destination))

-- Step 1: Answer the call
session:answer()
session:sleep(500)

-- Step 2: Hit backend to create a workflow run and get the bot WebSocket URL.
-- Backend returns TwiML XML: <Stream url="wss://..."/>
local payload = string.format(
    '{"CallSid":"%s","From":"%s","To":"%s","Direction":"inbound","CallStatus":"ringing","AccountSid":"%s"}',
    uuid, caller, destination, ACCOUNT_SID
)

log("INFO", "calling backend: " .. BACKEND_INBOUND_URL)
local response = http_post(BACKEND_INBOUND_URL, payload)
log("DEBUG", "backend response: " .. response)

-- Parse privateUrl first (internal ws://), fall back to public url
local ws_url = response:match('privateUrl="([^"]+)"') or response:match('<Stream[^>]+url="([^"]+)"')
if not ws_url or ws_url == "" then
    log("ERR", "no WebSocket URL in backend response — hanging up")
    session:hangup()
    return
end
log("INFO", "bot WebSocket URL: " .. ws_url)

-- Step 3: Register this call with the local fs_audio_bridge.
-- The bridge will connect to ws_url when FreeSWITCH streams audio to it.
local reg_body = string.format(
    '{"uuid":"%s","botWssUrl":"%s","accountSid":"%s"}',
    uuid, ws_url, ACCOUNT_SID
)
local reg_resp = http_post(BRIDGE_HTTP .. "/register", reg_body)
log("INFO", "bridge register response: " .. reg_resp)

-- Step 4: Start streaming audio through fs_audio_bridge.
-- FreeSWITCH sends PCM16 to the bridge; bridge relays to the backend bot.
local api = freeswitch.API()
local stream_cmd = string.format("%s start %s/?uuid=%s mono 8000", uuid, BRIDGE_WS, uuid)
local stream_resp = api:execute("uuid_audio_stream", stream_cmd)
log("INFO", "uuid_audio_stream: " .. (stream_resp or ""))

-- Step 5: Playback loop.
-- fs_audio_bridge writes bot audio to /tmp/bot_<uuid>_N.wav every 200ms.
-- We poll for each file, play it, delete it, then move to the next.
local play_index = 0
while session:ready() do
    local wav_path = string.format("%s/bot_%s_%d.wav", WAV_DIR, uuid, play_index)
    if file_exists(wav_path) then
        log("DEBUG", "playing " .. wav_path)
        session:execute("playback", wav_path)
        os.remove(wav_path)
        play_index = play_index + 1
    else
        session:sleep(WAV_POLL_MS)
    end
end

-- Step 6: Call ended — clean up.
log("INFO", "call ended, cleaning up uuid=" .. uuid)
api:execute("uuid_audio_stream", uuid .. " stop")
http_post(BRIDGE_HTTP .. "/stop", string.format('{"uuid":"%s"}', uuid))
