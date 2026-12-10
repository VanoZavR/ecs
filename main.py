import asyncio
import hmac
import json
import os
import time
from collections import deque
from typing import Optional

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response, StreamingResponse

app = FastAPI(title="ESP32 Video + Audio Baby Monitor")

STREAM_SECRET = os.getenv("STREAM_SECRET", "")
if not STREAM_SECRET:
    raise RuntimeError("STREAM_SECRET is not configured")
MAX_FRAME_SIZE = 2 * 1024 * 1024
MAX_AUDIO_CHUNK_SIZE = 8192
AUDIO_SAMPLE_RATE = 8000
TALK_QUEUE_MAX = 10  # at most two seconds of talkback audio

latest_frame: Optional[bytes] = None
latest_frame_sequence = 0
latest_frame_time = 0.0
frame_condition = asyncio.Condition()

latest_audio: Optional[bytes] = None
latest_audio_sequence = 0
audio_condition = asyncio.Condition()

# Phone -> ESP32 talkback. This is a bounded FIFO so speech stays in order,
# but an old network backlog is dropped instead of being heard late.
talk_queue: deque[tuple[int, bytes]] = deque()
talk_sequence = 0
talk_condition = asyncio.Condition()

video_uploads = 0
audio_uploads = 0
audio_rejected = 0
talk_uploads = 0
talk_dropped = 0


def check_secret(key: Optional[str]) -> None:
    if not key or not hmac.compare_digest(key.encode("utf-8"), STREAM_SECRET.encode("utf-8")):
        raise HTTPException(status_code=403, detail="Forbidden")


def is_valid_jpeg(data: bytes) -> bool:
    return len(data) >= 4 and data[:2] == b"\xff\xd8" and data[-2:] == b"\xff\xd9"


def no_cache() -> dict[str, str]:
    return {"Cache-Control": "no-cache, no-store, must-revalidate", "Pragma": "no-cache", "Expires": "0"}


@app.get("/health")
async def health():
    return {"status": "ok", "service": "ESP32 Video + Audio Baby Monitor"}


@app.post("/upload", response_class=Response)
async def upload_video(request: Request, key: Optional[str] = None):
    """Current HTTP camera endpoint. It stays unchanged for the proven video path."""
    global latest_frame, latest_frame_sequence, latest_frame_time, video_uploads
    check_secret(key)
    data = await request.body()
    if not data:
        raise HTTPException(status_code=400, detail="Empty frame")
    if len(data) > MAX_FRAME_SIZE:
        raise HTTPException(status_code=413, detail="Frame too large")
    if not is_valid_jpeg(data):
        raise HTTPException(status_code=400, detail="Invalid JPEG")
    async with frame_condition:
        latest_frame = data
        latest_frame_time = time.time()
        latest_frame_sequence += 1
        frame_condition.notify_all()
    video_uploads += 1
    return Response(status_code=200, content=b"")


@app.post("/audio", response_class=Response)
async def upload_audio(request: Request, key: Optional[str] = None):
    """Receives signed 16-bit little-endian PCM, 8 kHz, mono audio chunks."""
    global latest_audio, latest_audio_sequence, audio_uploads, audio_rejected
    check_secret(key)
    data = await request.body()
    if not data or len(data) > MAX_AUDIO_CHUNK_SIZE or len(data) % 2:
        audio_rejected += 1
        raise HTTPException(status_code=400, detail="Invalid PCM chunk")
    async with audio_condition:
        # Keep only the newest chunk. If a phone/network lags, old audio is
        # discarded rather than played late.
        latest_audio = data
        latest_audio_sequence += 1
        audio_condition.notify_all()
    audio_uploads += 1
    return Response(status_code=200, content=b"")


@app.get("/audio")
async def get_audio(after: int = 0, key: Optional[str] = None):
    """Long-poll the newest PCM chunk for the browser's Web Audio player."""
    check_secret(key)
    async with audio_condition:
        try:
            await asyncio.wait_for(
                audio_condition.wait_for(lambda: latest_audio is not None and latest_audio_sequence != after),
                timeout=12,
            )
        except asyncio.TimeoutError:
            return Response(status_code=204, headers=no_cache())
        data = latest_audio
        sequence = latest_audio_sequence
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            **no_cache(),
            "X-Audio-Sequence": str(sequence),
            "X-Audio-Sample-Rate": str(AUDIO_SAMPLE_RATE),
            "X-Audio-Format": "s16le-mono",
        },
    )


@app.post("/talk", response_class=Response)
async def upload_talk(request: Request, key: Optional[str] = None):
    """Phone microphone -> bounded PCM queue for the ESP32 speaker."""
    global talk_sequence, talk_uploads, talk_dropped
    check_secret(key)
    data = await request.body()
    if not data or len(data) > MAX_AUDIO_CHUNK_SIZE or len(data) % 2:
        raise HTTPException(status_code=400, detail="Invalid talkback PCM chunk")
    async with talk_condition:
        talk_sequence += 1
        if len(talk_queue) >= TALK_QUEUE_MAX:
            talk_queue.popleft()
            talk_dropped += 1
        talk_queue.append((talk_sequence, data))
        talk_condition.notify_all()
    talk_uploads += 1
    return Response(status_code=200, content=b"")


@app.get("/talk")
async def get_talk(after: int = 0, key: Optional[str] = None):
    """ESP32 polls the next queued PCM fragment in chronological order."""
    check_secret(key)
    async with talk_condition:
        try:
            await asyncio.wait_for(
                talk_condition.wait_for(lambda: any(sequence > after for sequence, _ in talk_queue)),
                timeout=12,
            )
        except asyncio.TimeoutError:
            return Response(status_code=204, headers=no_cache())
        sequence, data = next(item for item in talk_queue if item[0] > after)
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={**no_cache(), "X-Talk-Sequence": str(sequence), "X-Audio-Format": "s16le-mono"},
    )


@app.get("/status")
async def status(key: Optional[str] = None):
    check_secret(key)
    return {
        "server": "online",
        "has_frame": latest_frame is not None,
        "frame_size_bytes": len(latest_frame) if latest_frame else 0,
        "last_frame_seconds_ago": time.time() - latest_frame_time if latest_frame_time else None,
        "video_uploads": video_uploads,
        "audio_uploads": audio_uploads + ws_audio_uploads,
        "ws_audio_uploads": ws_audio_uploads,
        "ws_audio_gaps": ws_audio_gaps,
        "ws_audio_rejected": ws_audio_rejected,
        "ws_audio_age": round(time.monotonic() - ws_audio_at, 3) if ws_audio_at else None,
        "audio_rejected": audio_rejected,
        "audio_sample_rate_hz": AUDIO_SAMPLE_RATE,
        "talk_uploads": talk_uploads,
        "talk_queue": len(talk_queue),
        "talk_dropped": talk_dropped,
    }


@app.get("/snapshot")
async def snapshot(key: Optional[str] = None):
    check_secret(key)
    if latest_frame is None:
        raise HTTPException(status_code=404, detail="No frame available")
    return Response(content=latest_frame, media_type="image/jpeg", headers=no_cache())


async def generate_stream():
    last_sequence = 0
    while True:
        async with frame_condition:
            await frame_condition.wait_for(lambda: latest_frame is not None and latest_frame_sequence != last_sequence)
            frame = latest_frame
            last_sequence = latest_frame_sequence
        yield b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: " + str(len(frame)).encode() + b"\r\n\r\n"
        yield frame
        yield b"\r\n"


@app.get("/stream")
async def stream(key: Optional[str] = None):
    check_secret(key)
    return StreamingResponse(
        generate_stream(),
        media_type="multipart/x-mixed-replace; boundary=frame",
        headers={**no_cache(), "X-Accel-Buffering": "no"},
    )


@app.get("/", response_class=HTMLResponse)
async def index(key: Optional[str] = None):
    check_secret(key)
    key_json = json.dumps(key)
    return f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ESP32 Video Baby Monitor</title>
<style>html,body{{margin:0;background:#111;color:#fff;font-family:Arial,sans-serif}}body{{text-align:center;padding:15px}}h1{{font-size:22px}}.camera{{display:block;width:100%;max-width:640px;margin:auto;border-radius:8px}}button{{margin:12px 5px;padding:12px 18px;font-size:16px;border:0;border-radius:8px;background:#00a85a;color:#fff}}input{{width:180px}}#audioState{{color:#aaa;font-size:14px}}</style>
</head><body><h1>ESP32 Video Baby Monitor</h1>
<img class="camera" src="/stream?key={key}" alt="Camera stream">
<button id="audioButton">Включить звук</button><button id="talkButton">Говорить няне</button><br>
<label>Громкость: <input id="volume" type="range" min="0" max="100" value="80"></label><div id="audioState">Звук выключен</div>
<script>
const key = {key_json}; let context, playGain, nextPlay = 0, sequence = 0, running = false;
function playPcm(buffer) {{
  const input = new Int16Array(buffer); const audio = context.createBuffer(1, input.length, 8000);
  const channel = audio.getChannelData(0); for (let i = 0; i < input.length; i++) channel[i] = input[i] / 32768;
  const source = context.createBufferSource(); source.buffer = audio; source.connect(playGain);
  const now = context.currentTime; if (nextPlay < now + 0.45) nextPlay = now + 0.45;
  source.start(nextPlay); nextPlay += audio.duration;
}}
async function receiveAudio() {{
  while (running) {{
    try {{
      const response = await fetch(`/audio?key=${{encodeURIComponent(key)}}&after=${{sequence}}`, {{cache:"no-store"}});
      if (response.status === 204) continue;
      if (!response.ok) throw new Error(`HTTP ${{response.status}}`);
      sequence = Number(response.headers.get("X-Audio-Sequence")); playPcm(await response.arrayBuffer());
      document.getElementById("audioState").textContent = "Звук подключён";
    }} catch (error) {{ document.getElementById("audioState").textContent = "Ошибка звука: " + error; await new Promise(r => setTimeout(r, 1000)); }}
  }}
}}
document.getElementById("audioButton").onclick = async () => {{
  const button = document.getElementById("audioButton");
  if (running) {{ running = false; await context.close(); button.textContent = "Включить звук"; document.getElementById("audioState").textContent = "Звук выключен"; return; }}
  context = new (window.AudioContext || window.webkitAudioContext)({{sampleRate:8000}}); playGain = context.createGain(); playGain.connect(context.destination); playGain.gain.value = document.getElementById("volume").value / 100;
  await context.resume(); nextPlay = 0; running = true; button.textContent = "Выключить звук"; receiveAudio();
}};
document.getElementById("volume").oninput = event => {{ if (playGain) playGain.gain.value = event.target.value / 100; }};
let talking = false, talkContext, talkSource, talkProcessor, talkMute, talkStream, talkSamples = [], talkBusy = false;
function downsampleTo8k(input, sourceRate) {{
  const ratio = sourceRate / 8000, out = new Int16Array(Math.floor(input.length / ratio));
  for (let i = 0; i < out.length; i++) {{
    const start = Math.floor(i * ratio), end = Math.min(input.length, Math.floor((i + 1) * ratio));
    let sum = 0; for (let j = start; j < end; j++) sum += input[j];
    out[i] = Math.max(-32768, Math.min(32767, Math.round((sum / Math.max(1, end - start)) * 32767)));
  }} return out;
}}
async function sendTalk(samples) {{
  if (talkBusy) return; talkBusy = true;
  try {{ await fetch(`/talk?key=${{encodeURIComponent(key)}}`, {{method:"POST", headers:{{"Content-Type":"application/octet-stream"}}, body:samples.buffer}}); }}
  finally {{ talkBusy = false; }}
}}
document.getElementById("talkButton").onclick = async () => {{
  const button = document.getElementById("talkButton");
  if (talking) {{ talking = false; talkProcessor.disconnect(); talkSource.disconnect(); talkMute.disconnect(); talkStream.getTracks().forEach(t => t.stop()); await talkContext.close(); button.textContent = "Говорить няне"; return; }}
  talkStream = await navigator.mediaDevices.getUserMedia({{audio:{{echoCancellation:true,noiseSuppression:true,autoGainControl:true}}}});
  talkContext = new (window.AudioContext || window.webkitAudioContext)(); await talkContext.resume();
  talkSource = talkContext.createMediaStreamSource(talkStream); talkProcessor = talkContext.createScriptProcessor(4096, 1, 1);
  talkProcessor.onaudioprocess = event => {{
    const pcm = downsampleTo8k(event.inputBuffer.getChannelData(0), talkContext.sampleRate);
    for (const sample of pcm) talkSamples.push(sample);
    while (talkSamples.length >= 1600) sendTalk(new Int16Array(talkSamples.splice(0, 1600)));
  }};
  talkMute = talkContext.createGain(); talkMute.gain.value = 0; talkSource.connect(talkProcessor); talkProcessor.connect(talkMute); talkMute.connect(talkContext.destination); talking = true; button.textContent = "Остановить разговор";
}};
</script></body></html>"""


@app.on_event("startup")
async def startup():
    print("ESP32 BABY MONITOR: video, audio and phone talkback relay")


# SERVER-003: existing WSS video transport + optional PCM on the same connection.
# Raw JPEG is unchanged. Audio is PCM1 + uint32 little-endian seq + 3200 PCM bytes.
WS_MAX_FRAME_SIZE = 32 * 1024
WS_VIDEO_IDLE_TIMEOUT = 30.0
WS_PCM_SIZE = 3200
WS_PCM_HEADER = 8
WS_PCM_MAGIC = b"PCM1"
WS_AUDIO_TTL = 0.6
WS_AUDIO_SEND_TIMEOUT = 2.0

ws_video_session = 0
ws_active_session = 0
ws_audio_uploads = 0
ws_audio_gaps = 0
ws_audio_rejected = 0
ws_audio_at = 0.0
ws_audio_serial = 0
# A bounded ring; never wait for a listener from the ESP receive handler.
ws_audio_ring: deque[tuple[int, float, bytes]] = deque(maxlen=4)
ws_audio_condition = asyncio.Condition()


def ws_valid_key(key: Optional[str]) -> bool:
    return bool(key) and hmac.compare_digest(key.encode("utf-8"), STREAM_SECRET.encode("utf-8"))


async def reset_ws_audio(session: int, *, ending: bool = False):
    global ws_active_session, ws_audio_at
    async with ws_audio_condition:
        if ending and ws_active_session != session:
            return
        if not ending and session != ws_video_session:
            return
        ws_active_session = 0 if ending else session
        ws_audio_ring.clear()
        ws_audio_at = 0.0
        ws_audio_condition.notify_all()


@app.websocket("/ws/video")
async def websocket_video(websocket: WebSocket):
    global latest_frame, latest_frame_sequence, latest_frame_time, video_uploads
    global ws_video_session, ws_audio_uploads, ws_audio_gaps, ws_audio_rejected
    global ws_audio_serial, ws_audio_at

    if not ws_valid_key(websocket.headers.get("x-device-key")):
        print("WS VIDEO: AUTH REJECTED", flush=True)
        await websocket.close(code=1008)
        return
    await websocket.accept()
    async with frame_condition:
        ws_video_session += 1
        session = ws_video_session
    await reset_ws_audio(session)
    print(f"WS VIDEO: CONNECTED session={session}", flush=True)

    received = rejected = total_bytes = 0
    pcm_received = pcm_rejected = pcm_gaps = 0
    previous_pcm = None
    window_frames = window_bytes = window_pcm = 0
    window_started = time.monotonic()
    try:
        while True:
            message = await asyncio.wait_for(websocket.receive(), timeout=WS_VIDEO_IDLE_TIMEOUT)
            if message["type"] == "websocket.disconnect":
                break
            if session != ws_video_session:
                await websocket.close(code=1000)
                break
            data = message.get("bytes")
            if data is not None and data.startswith(WS_PCM_MAGIC):
                if len(data) != WS_PCM_HEADER + WS_PCM_SIZE:
                    pcm_rejected += 1
                    ws_audio_rejected += 1
                else:
                    seq = int.from_bytes(data[4:8], "little")
                    step = (seq - previous_pcm) & 0xffffffff if previous_pcm is not None else 1
                    if not 1 <= step < 0x80000000:
                        pcm_rejected += 1
                        ws_audio_rejected += 1
                    else:
                        previous_pcm = seq
                        async with ws_audio_condition:
                            if session == ws_active_session == ws_video_session:
                                ws_audio_gaps += step - 1
                                pcm_gaps += step - 1
                                ws_audio_serial += 1
                                ws_audio_uploads += 1
                                ws_audio_at = time.monotonic()
                                ws_audio_ring.append((ws_audio_serial, ws_audio_at, data))
                                pcm_received += 1
                                window_pcm += 1
                                ws_audio_condition.notify_all()
            elif data is not None and len(data) <= WS_MAX_FRAME_SIZE and is_valid_jpeg(data):
                async with frame_condition:
                    if session == ws_video_session:
                        latest_frame = data
                        latest_frame_time = time.time()
                        latest_frame_sequence += 1
                        video_uploads += 1
                        frame_condition.notify_all()
                        received += 1
                        total_bytes += len(data)
                        window_frames += 1
                        window_bytes += len(data)
            else:
                rejected += 1

            now = time.monotonic()
            dt = now - window_started
            if dt >= 5.0:
                print(f"WS VIDEO STAT session={session} frames={received} rejected={rejected} "
                      f"fps={window_frames/dt:.2f} speed={window_bytes/dt/1024:.2f} KiB/s "
                      f"audio={pcm_received} audio_fps={window_pcm/dt:.2f} "
                      f"audio_speed={window_pcm*WS_PCM_SIZE/dt/1024:.2f} KiB/s "
                      f"audio_gaps={pcm_gaps} audio_rejected={pcm_rejected}", flush=True)
                window_frames = window_bytes = window_pcm = 0
                window_started = now
    except asyncio.TimeoutError:
        print(f"WS VIDEO: IDLE TIMEOUT session={session}", flush=True)
        try:
            await asyncio.wait_for(websocket.close(code=1001), timeout=2)
        except (WebSocketDisconnect, RuntimeError, OSError, asyncio.TimeoutError):
            pass
    except (WebSocketDisconnect, RuntimeError, OSError):
        pass
    finally:
        await reset_ws_audio(session, ending=True)
        print(f"WS VIDEO: DISCONNECTED session={session} frames={received} bytes={total_bytes} "
              f"rejected={rejected} audio={pcm_received} audio_gaps={pcm_gaps}", flush=True)


# SERVER-004: one-way, independently bounded subscriber; no microphone on phone.
@app.websocket("/ws/listen")
async def websocket_listen(websocket: WebSocket):
    if not ws_valid_key(websocket.query_params.get("key")):
        await websocket.close(code=1008)
        return
    await websocket.accept()
    async with ws_audio_condition:
        session = ws_active_session
        cursor = ws_audio_serial  # never replay packets from before the tap
    try:
        await asyncio.wait_for(websocket.send_text("waiting"), timeout=WS_AUDIO_SEND_TIMEOUT)
        while True:
            packet = None
            reset = False
            async with ws_audio_condition:
                try:
                    await asyncio.wait_for(ws_audio_condition.wait_for(
                        lambda: ws_active_session != session or ws_audio_serial > cursor), timeout=2.0)
                except asyncio.TimeoutError:
                    pass
                if ws_active_session != session:
                    session = ws_active_session
                    cursor = ws_audio_serial
                    reset = True
                else:
                    now = time.monotonic()
                    pending = [(n, t, d) for n, t, d in ws_audio_ring
                               if n > cursor and now - t <= WS_AUDIO_TTL]
                    if pending:
                        # At most two fresh chunks of catch-up; skip older ones.
                        n, _, packet = pending[-2] if len(pending) >= 2 else pending[-1]
                        cursor = n
                    else:
                        cursor = ws_audio_serial
            if reset:
                await asyncio.wait_for(websocket.send_text("reset"), timeout=WS_AUDIO_SEND_TIMEOUT)
            elif packet is not None:
                await asyncio.wait_for(websocket.send_bytes(packet), timeout=WS_AUDIO_SEND_TIMEOUT)
            else:
                await asyncio.wait_for(websocket.send_text("waiting"), timeout=WS_AUDIO_SEND_TIMEOUT)
    except (WebSocketDisconnect, RuntimeError, OSError, asyncio.TimeoutError):
        pass
    finally:
        try:
            await asyncio.wait_for(websocket.close(), timeout=WS_AUDIO_SEND_TIMEOUT)
        except (WebSocketDisconnect, RuntimeError, OSError, asyncio.TimeoutError):
            pass
