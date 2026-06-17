"""
ServiceBridge — lokal bridge server.

Vazifalar:
  1. FastAPI /api/v1/gate/camera/event  : kamera ANPR event → cloud
  2. FastAPI /api/v1/gate/qr/event      : terminal QR event → cloud

Run:
  python main.py
"""
import asyncio
import io
import logging
import os
from contextlib import asynccontextmanager

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import Response
from PIL import Image

load_dotenv()

CLOUD_BASE    = os.getenv("CLOUD_BASE")
CLOUD_CAM_URL = ""
CLOUD_QR_URL  = ""

GATE_CAM_IP   = os.getenv("GATE_CAM_IP")
GATE_CAM_USER = os.getenv("GATE_CAM_USER")
GATE_CAM_PASS = os.getenv("GATE_CAM_PASS")
CAM_URL       = f"http://{GATE_CAM_IP}/ISAPI/Streaming/channels/1/picture"
CAM_AUTH      = httpx.DigestAuth(GATE_CAM_USER, GATE_CAM_PASS)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

_cam_client:   httpx.AsyncClient | None = None
_cloud_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global _cam_client, _cloud_client
    _cam_client   = httpx.AsyncClient(auth=CAM_AUTH, timeout=5.0)
    _cloud_client = httpx.AsyncClient(timeout=30.0)
    yield
    await _cam_client.aclose()
    await _cloud_client.aclose()


app = FastAPI(lifespan=lifespan)



def compress_jpeg(data: bytes, max_width: int = 480, quality: int = 25) -> bytes:
    img = Image.open(io.BytesIO(data))
    if img.width > max_width:
        ratio = max_width / img.width
        img = img.resize((max_width, int(img.height * ratio)), Image.LANCZOS)
    buf = io.BytesIO()
    img.convert("RGB").save(buf, format="JPEG", quality=quality, optimize=True)
    return buf.getvalue()


async def fetch_snapshot() -> bytes | None:
    try:
        r = await _cam_client.get(CAM_URL)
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


async def _forward_qr(body: bytes, content_type: str) -> None:
    try:
        jpeg = await fetch_snapshot()
        if jpeg:
            body = body + b"\r\n" + jpeg
        resp = await _cloud_client.post(CLOUD_QR_URL, content=body, headers={"Content-Type": content_type})
        log.info("qr/event → %d: %s", resp.status_code, resp.text[:80])
    except Exception as e:
        log.error("qr/event xato: %s", e)


async def _forward_cam(body: bytes, content_type: str) -> None:
    try:
        if b"\xff\xd8\xff" in body:
            body = _compress_jpeg_in_body(body)
            log.info("JPEG compressed → %d bytes", len(body))
        else:
            jpeg = await fetch_snapshot()
            if jpeg:
                body = body + b"\r\n" + jpeg
                log.info("snapshot qo'shildi: %d bytes", len(jpeg))
        resp = await _cloud_client.post(CLOUD_CAM_URL, content=body, headers={"Content-Type": content_type})
        log.info("camera/event → %d", resp.status_code)
    except Exception as e:
        log.error("camera/event xato: %s", e)



@app.get("/")
def root():
    return {"message": "Ok"}


@app.post("/api/v1/gate/qr/event")
async def qr_event_bridge(request: Request):
    body         = await request.body()
    content_type = request.headers.get("content-type", "application/octet-stream")

    if b"heartBeat" in body or b'"employeeNoString"' not in body:
        return Response(content=b'{"ok":true}', media_type="application/json")

    log.info("terminal event %d bytes", len(body))
    asyncio.create_task(_forward_qr(body, content_type))
    return Response(content=b'{"ok":true}', media_type="application/json")


@app.post("/api/v1/gate/camera/event")
async def camera_event(request: Request):
    body         = await request.body()
    content_type = request.headers.get("content-type", "application/octet-stream")
    log.info("camera event %d bytes", len(body))

    asyncio.create_task(_forward_cam(body, content_type))
    return Response(content=b'{"ok":true}', media_type="application/json")




if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
