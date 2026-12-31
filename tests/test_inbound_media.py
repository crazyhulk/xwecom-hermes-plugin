"""Inbound video/voice media: a ``msgtype=video`` callback used to extract nothing and hit the
adapter's empty-message drop path. Now ``_extract_media`` refs video/voice top-level, mixed, and
quote; the inbound cap is the documented 100MB callback limit; A/V container magic is sniffed when
the CDN labels the bytes octet-stream; a voice transcript with no media short-circuits cleanly.

The host overrides only the two leaf helpers (``_download_remote_bytes`` / ``_store_media``), so the
real ``_extract_media`` / ``_cache_media`` / sniffing code runs in every test.
"""
from __future__ import annotations

import asyncio
import pathlib
import sys

_ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT))

from xwecom import media as media_mod  # noqa: E402
from xwecom.media import INBOUND_MEDIA_MAX_BYTES, WeComMediaMixin  # noqa: E402


class _Host(WeComMediaMixin):
    name = "xw-test"

    def __init__(self, ctype="application/octet-stream", raw=b""):
        self.ctype, self.raw = ctype, raw
        self.downloads: list[tuple[str, int]] = []
        self.stored: list[dict] = []

    async def _download_remote_bytes(self, url, max_bytes):
        self.downloads.append((url, max_bytes))
        return self.raw, {"content-type": self.ctype}

    async def _store_media(self, kind, raw, ext, image_mime, filename, doc_mime, origin):
        self.stored.append(dict(kind=kind, raw=raw, ext=ext, image_mime=image_mime,
                                filename=filename, mime=doc_mime, origin=origin))
        return (f"/tmp/{kind}-{len(self.stored)}", doc_mime)


def run(coro):
    return asyncio.run(coro)


def test_top_level_video_is_extracted():
    host = _Host("video/mp4", b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00")
    paths, types = run(host._extract_media({"msgtype": "video", "video": {"url": "https://cdn/1.mp4"}}))
    assert paths == ["/tmp/video-1"], paths
    assert types == ["video/mp4"], types


def test_mixed_video_and_voice_items_are_extracted():
    host = _Host("video/mp4", b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00")
    body = {"msgtype": "mixed", "mixed": {"msg_item": [
        {"msgtype": "text", "text": {"content": "看这个"}},
        {"msgtype": "video", "video": {"url": "https://cdn/2.mp4"}},
        {"msgtype": "voice", "voice": {"url": "https://cdn/3.amr"}},
    ]}}
    paths, types = run(host._extract_media(body))
    assert len(paths) == 2, paths
    assert [s["kind"] for s in host.stored] == ["video", "voice"]


def test_quote_video_is_extracted():
    host = _Host("video/mp4", b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00")
    body = {"msgtype": "text", "text": {"content": "回这个"},
            "quote": {"msgtype": "video", "video": {"url": "https://cdn/4.mp4"}}}
    paths, types = run(host._extract_media(body))
    assert paths == ["/tmp/video-1"], paths


def test_voice_without_media_produces_no_ref_and_no_download():
    """A voice callback is only the platform STT transcript: no url/base64, so nothing is fetched
    or cached. The transcript itself is routed via _extract_text."""
    host = _Host()
    paths, types = run(host._extract_media({"msgtype": "voice", "voice": {"content": "你好"}}))
    assert paths == [] and types == [], (paths, types)
    assert host.downloads == [] and host.stored == []


def test_voice_with_media_url_is_still_cached():
    """Future/self-hosted callbacks may carry a voice URL: that must not be short-circuited away."""
    host = _Host("application/octet-stream", b"#!AMR\n\x00")
    paths, types = run(host._extract_media({"msgtype": "voice", "voice": {"url": "https://cdn/v.amr"}}))
    assert paths == ["/tmp/voice-1"], paths
    assert types == ["audio/amr"], types


def test_inbound_download_cap_is_the_100mb_callback_limit():
    assert INBOUND_MEDIA_MAX_BYTES == 100 * 1024 * 1024
    assert INBOUND_MEDIA_MAX_BYTES != media_mod.ABSOLUTE_MAX_BYTES
    host = _Host("video/mp4", b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00")
    run(host._extract_media({"msgtype": "video", "video": {"url": "https://cdn/5.mp4"}}))
    assert [cap for _, cap in host.downloads] == [INBOUND_MEDIA_MAX_BYTES]


def test_detect_av_mime_magics():
    d = WeComMediaMixin._detect_av_mime
    assert d(b"\x00\x00\x00\x18ftypmp42\x00") == ("video/mp4", ".mp4")
    assert d(b"#!AMR\n\x00") == ("audio/amr", ".amr")
    assert d(b"\x02#!SILK_V3") == ("audio/silk", ".silk")
    assert d(b"OggS\x00\x02") == ("audio/ogg", ".ogg")
    assert d(b"RIFF\x00\x00\x00\x00WAVEfmt ") == ("audio/wav", ".wav")
    assert d(b"\x1aE\xdf\xa3\x01") == ("video/webm", ".webm")
    assert d(b"not-a-known-container") is None


def test_octet_stream_cdn_sniffs_container_mime_for_video():
    """WeCom's CDN labels A/V as generic octet-stream; downstream must still see a real mime."""
    raw = b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 16
    host = _Host("application/octet-stream", raw)
    paths, types = run(host._extract_media({"msgtype": "video", "video": {"url": "https://cdn/6.mp4"}}))
    assert types == ["video/mp4"], types
    assert host.stored[0]["ext"] == ".mp4", host.stored


def test_octet_stream_base64_video_gets_extension_and_mime():
    import base64
    raw = b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 16
    host = _Host()
    body = {"msgtype": "video", "video": {"base64": base64.b64encode(raw).decode(), "filename": "clip"}}
    paths, types = run(host._extract_media(body))
    assert types == ["video/mp4"], types
    assert host.stored[0]["filename"] == "clip.mp4", host.stored


def test_derive_message_type_maps_video_to_video_unless_text_accompanies():
    from xwecom.adapter import WeComAdapter
    from gateway.platforms.event import MessageType
    assert WeComAdapter._derive_message_type({"msgtype": "video"}, "", ["video/mp4"]) == MessageType.VIDEO
    assert WeComAdapter._derive_message_type({"msgtype": "video"}, "看下", ["video/mp4"]) == MessageType.TEXT
    # no regression for the older paths
    assert WeComAdapter._derive_message_type({"msgtype": "image"}, "", ["image/jpeg"]) == MessageType.PHOTO
    assert WeComAdapter._derive_message_type({"msgtype": "voice"}, "转写", []) == MessageType.VOICE
