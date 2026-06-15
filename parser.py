import xml.etree.ElementTree as ET

_NS_HIK20 = "http://www.hikvision.com/ver20/XMLSchema"
_NS_HIK10 = "http://www.hikvision.com/ver10/XMLSchema"
_NS_ISAPI = "http://www.isapi.org/ver20/XMLSchema"
_ALL_NS = [_NS_HIK20, _NS_HIK10, _NS_ISAPI, ""]

_START_TAG = b"<EventNotificationAlert"
_END_TAG   = b"</EventNotificationAlert>"
_JPEG_SOI  = b"\xff\xd8\xff"
_JPEG_EOI  = b"\xff\xd9"


def _text(element, tag: str) -> str:
    for ns in _ALL_NS:
        val = element.findtext(f"{{{ns}}}{tag}" if ns else tag)
        if val:
            return val
    return ""


def _find(element, tag: str):
    for ns in _ALL_NS:
        node = element.find(f"{{{ns}}}{tag}" if ns else tag)
        if node is not None:
            return node
    return None


def _extract_xml(body: bytes) -> str | None:
    start = body.find(_START_TAG)
    if start == -1:
        return None
    end = body.find(_END_TAG, start)
    if end == -1:
        return None
    return body[start : end + len(_END_TAG)].decode("utf-8", errors="ignore")


def extract_jpeg(body: bytes) -> bytes | None:
    start = body.find(_JPEG_SOI)
    if start == -1:
        return None
    end = body.rfind(_JPEG_EOI)
    if end == -1:
        return None
    return body[start : end + 2]


def parse_anpr(body: bytes) -> dict | None:
    xml_text = _extract_xml(body)
    if not xml_text:
        return None

    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return None

    event_type = _text(root, "eventType")
    if not event_type or event_type == "heartBeat":
        return None

    anpr_node = _find(root, "ANPR")
    if anpr_node is None:
        return None

    plate = _text(anpr_node, "licensePlate").upper().strip()
    if not plate or plate == "UNKNOWN":
        return None

    confidence_raw = _text(anpr_node, "confidenceLevel")
    confidence = int(confidence_raw) if confidence_raw.isdigit() else None
    if confidence is not None and confidence == 0:
        return None

    return {
        "plate":      plate,
        "event_type": event_type,
        "direction":  _text(anpr_node, "direction") or None,
        "confidence": confidence,
        "datetime":   _text(root, "dateTime") or None,
        "ip_address": _text(root, "ipAddress") or None,
        "country":    _text(anpr_node, "country") or None,
    }


def parse_anpr_with_image(body: bytes) -> tuple[dict | None, bytes | None]:
    return parse_anpr(body), extract_jpeg(body)
