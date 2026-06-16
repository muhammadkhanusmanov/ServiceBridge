"""
ServiceBridge — lokal bridge server.

Vazifalar:
  1. FastAPI /api/v1/gate/camera/event  : kamera ANPR event → cloud
  2. run_qr_bridge()                    : terminal alertStream → cloud

Run:
  python main.py
"""
import asyncio
import io
import logging

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import Response
from PIL import Image

# ── Cloud endpoints ──────────────────────────────────────────────────────────
CLOUD_BASE    = "https://os.parchasales.uz/api/v1"
CLOUD_CAM_URL = f"{CLOUD_BASE}/gate/camera/event"
CLOUD_QR_URL  = f"{CLOUD_BASE}/gate/qr/event"

# ── Local devices ────────────────────────────────────────────────────────────
GATE_CAM_IP   = "192.168.215.61"
GATE_CAM_USER = "admin"
GATE_CAM_PASS = "Sam_Dahua"
CAM_URL       = f"http://{GATE_CAM_IP}/ISAPI/Streaming/channels/1/picture"
CAM_AUTH      = httpx.DigestAuth(GATE_CAM_USER, GATE_CAM_PASS)

TERMINAL_IP   = "192.168.215.60"
TERMINAL_USER = "admin"
TERMINAL_PASS = "SamDahua"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

app = FastAPI()


# ── Helpers ──────────────────────────────────────────────────────────────────

def compress_jpeg(data: bytes, max_width: int = 1280, quality: int = 60) -> bytes:
    img = Image.open(io.BytesIO(data))
    if img.width > max_width:
        ratio = max_width / img.width
        img = img.resize((max_width, int(img.height * ratio)), Image.LANCZOS)
    buf = io.BytesIO()
    img.convert("RGB").save(buf, format="JPEG", quality=quality, optimize=True)
    return buf.getvalue()


async def fetch_snapshot() -> bytes | None:
    try:
        async with httpx.AsyncClient(auth=CAM_AUTH, timeout=5.0) as c:
            r = await c.get(CAM_URL)
            if r.status_code == 200 and b"\xff\xd8" in r.content:
                return compress_jpeg(r.content)
    except Exception as e:
        log.error("snapshot error: %s", e)
    return None


def _compress_jpeg_in_body(body: bytes) -> bytes:
    start = body.find(b"\xff\xd8\xff")
    end   = body.rfind(b"\xff\xd9")
    if start == -1 or end == -1:
        return body
    compressed = compress_jpeg(body[start : end + 2])
    return body[:start] + compressed + body[end + 2:]


# ── Camera event endpoint ─────────────────────────────────────────────────────

@app.get("/")
def root():
    return {"message": "ServiceBridge ishlayapti!"}


@app.post("/api/v1/gate/camera/event")
async def camera_event(request: Request):
    body         = await request.body()
    content_type = request.headers.get("content-type", "application/octet-stream")
    log.info("camera event %d bytes", len(body))

    if b"\xff\xd8\xff" in body:
        body = _compress_jpeg_in_body(body)
        log.info("JPEG compressed → %d bytes", len(body))
    else:
        jpeg = await fetch_snapshot()
        if jpeg:
            body = body + b"\r\n" + jpeg
            log.info("snapshot qo'shildi: %d bytes", len(jpeg))

    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(
            CLOUD_CAM_URL,
            content=body,
            headers={"Content-Type": content_type},
        )
    log.info("camera/event → %d", resp.status_code)

    return Response(
        content=resp.content,
        status_code=resp.status_code,
        media_type=resp.headers.get("content-type", "application/json"),
    )


# ── QR / Terminal bridge ──────────────────────────────────────────────────────

async def forward_qr_event(part: bytes) -> None:
    if b"heartBeat" in part:
        return
    # employeeNoString yo'q → scan event emas (door/sensor/status event)
    if b'"employeeNoString"' not in part:
        return

    jpeg = await fetch_snapshot()
    if jpeg:
        part = part + b"\r\n" + jpeg

    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.post(
            CLOUD_QR_URL,
            content=part,
            headers={"Content-Type": "text/plain"},
        )
    log.info("qr/event → %d: %s", resp.status_code, resp.text[:120])


async def run_qr_bridge() -> None:
    stream_url = f"http://{TERMINAL_IP}/ISAPI/Event/notification/alertStream"
    while True:
        try:
            auth    = httpx.DigestAuth(TERMINAL_USER, TERMINAL_PASS)
            timeout = httpx.Timeout(connect=10.0, read=None, write=10.0, pool=10.0)

            async with httpx.AsyncClient(auth=auth, timeout=timeout) as client:
                log.info("terminal ga ulanmoqda: %s", stream_url)
                async with client.stream("GET", stream_url) as resp:
                    if resp.status_code != 200:
                        log.error("terminal HTTP %d", resp.status_code)
                        await asyncio.sleep(5)
                        continue

                    ct       = resp.headers.get("content-type", "")
                    boundary = b"MIME_boundary"
                    for seg in ct.split(";"):
                        seg = seg.strip()
                        if seg.startswith("boundary="):
                            boundary = seg[9:].strip().encode()
                            break

                    sep    = b"--" + boundary
                    buffer = b""
                    log.info("ulandi, boundary=%s", boundary.decode())

                    async for chunk in resp.aiter_bytes(chunk_size=4096):
                        buffer += chunk
                        while True:
                            start = buffer.find(sep)
                            if start == -1:
                                break
                            nxt = buffer.find(sep, start + len(sep))
                            if nxt == -1:
                                break
                            part   = buffer[start:nxt]
                            buffer = buffer[nxt:]
                            await forward_qr_event(part)

        except asyncio.CancelledError:
            return
        except Exception as e:
            log.error("qr bridge xato: %s, 5s da qayta ulanadi", e)
            await asyncio.sleep(5)


# ── Entry point ───────────────────────────────────────────────────────────────

async def _main() -> None:
    import uvicorn
    config = uvicorn.Config(app, host="0.0.0.0", port=8080, log_level="info")
    server = uvicorn.Server(config)
    await asyncio.gather(
        server.serve(),
        run_qr_bridge(),
    )


if __name__ == "__main__":
    asyncio.run(_main())
