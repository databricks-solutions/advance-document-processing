"""Prepare audio for ai_transcribe: read each file's headers, then pass it through
as is, convert it, split it, or record why it can't be sent.

ai_transcribe takes MP3, WAV, FLAC, Opus, and M4A, up to 1 hour and 512 MB per
call, with no options. This module decides per file:

- ``direct``: a supported format within the limits, transcribed as is;
- ``transcode``: uncompressed AIFF, rewritten as WAV (same samples, no codec);
- ``split``: WAV (or AIFF) longer than ``max_part_seconds`` (default just under
  1 hour) or over 512 MB, cut into equal WAV parts on frame boundaries, each with
  its time offset;
- ``too_short``: under ``MIN_SECONDS`` of audio, so there's nothing to transcribe
  (ai_transcribe returns "An unknown error occurred." on a few milliseconds);
- ``unsupported_format``: a format ai_transcribe rejects (WMA, AMR, AAC, Ogg
  Vorbis, compressed AIFF-C); converting it needs an audio codec library;
- ``over_limit``: compressed audio (MP3, M4A, FLAC, Opus) over 1 hour or 512 MB;
  splitting it needs re-encoding;
- ``error``: the file's headers can't be read.

Only permissively licensed code: ``tinytag`` (MIT) reads the headers; the
standard library does the AIFF rewrite and the WAV split. The last two gaps are
what an FFmpeg-based library (e.g. PyAV) would close; see the README. No Spark.
"""

from __future__ import annotations

import io
import math
import struct
import wave
from dataclasses import asdict, dataclass, field

from manifest import (
    ROUTE_TRANSCRIBE,
    SKIP_AUDIO_FORMAT,
    SKIP_AUDIO_OVER_LIMIT,
    SKIP_AUDIO_TOO_SHORT,
    SKIP_PARSE_ERROR,
    ManifestRow,
    make_file_id,
    sha256,
)

PROCESSOR_VERSION = "0.2.1"  # 0.2.1: compressed audio held to the 1-hour call limit

SUPPORTED_EXTS = {"mp3", "wav", "flac", "opus", "m4a"}
PCM_EXTS = {"wav", "aiff"}  # what this module can convert or split
MAX_CALL_SECONDS = 3600.0
MAX_CALL_BYTES = 512 * 1024 * 1024
MAX_PART_BYTES = 500 * 1024 * 1024  # a margin under the size limit
DEFAULT_MAX_PART_SECONDS = 3540.0  # 59 minutes: a margin under the 1-hour limit

ACTION_DIRECT, ACTION_TRANSCODE, ACTION_SPLIT, ACTION_ERROR = "direct", "transcode", "split", "error"
ACTION_TOO_SHORT = "too_short"
ACTION_UNSUPPORTED_FORMAT, ACTION_OVER_LIMIT = "unsupported_format", "over_limit"
MIN_SECONDS = 0.5  # shorter audio isn't sent to ai_transcribe (it fails on it)

# Decisions that aren't sent to ai_transcribe, and the skip reason on the manifest row.
NOT_SENT = {
    ACTION_ERROR: SKIP_PARSE_ERROR,
    ACTION_TOO_SHORT: SKIP_AUDIO_TOO_SHORT,
    ACTION_UNSUPPORTED_FORMAT: SKIP_AUDIO_FORMAT,
    ACTION_OVER_LIMIT: SKIP_AUDIO_OVER_LIMIT,
}

_CONTAINERS = {"_ID3": "mp3", "_MP4": "mp4", "_Wave": "wav", "_Aiff": "aiff", "_Flac": "flac", "_Ogg": "ogg",
               "_Wma": "wma"}

PLAN_COLUMNS: list[tuple[str, str]] = [
    ("file_id", "STRING"),
    ("root_file_id", "STRING"),
    ("path", "STRING"),
    ("ext", "STRING"),
    ("codec", "STRING"),
    ("duration_s", "DOUBLE"),
    ("sample_rate", "INT"),
    ("channels", "INT"),
    ("size_bytes", "BIGINT"),
    ("action", "STRING"),
    ("parts", "ARRAY<STRUCT<part_file_id: STRING, part_index: INT, offset_s: DOUBLE, duration_s: DOUBLE, path: STRING>>"),
    ("error", "STRING"),
    ("content_sha256", "STRING"),
    ("processor_version", "STRING"),
]
PLAN_DDL = ", ".join(f"{n} {t}" for n, t in PLAN_COLUMNS)


class UnsupportedAudio(ValueError):
    """Audio this module can't convert without a codec library."""


@dataclass
class AudioInfo:
    codec: str | None  # container, from the headers: mp3, mp4, wav, aiff, flac, ogg, wma
    duration_s: float | None
    sample_rate: int | None
    channels: int | None


@dataclass
class Part:
    part_file_id: str
    part_index: int
    offset_s: float
    duration_s: float
    path: str


@dataclass
class AudioPlan:
    action: str
    info: AudioInfo | None
    parts: list[Part] = field(default_factory=list)
    children: list[tuple[ManifestRow, bytes]] = field(default_factory=list)
    error: str | None = None


def probe(data: bytes) -> AudioInfo:
    """Container, duration, sample rate, and channels, from the file's headers
    (nothing is decoded). Raises when the headers can't be read."""
    from tinytag import TinyTag

    tag = TinyTag.get(file_obj=io.BytesIO(data))
    if not tag.duration:
        raise ValueError("no duration in the file headers")
    return AudioInfo(codec=_CONTAINERS.get(type(tag).__name__, type(tag).__name__.lstrip("_").lower()),
                     duration_s=float(tag.duration), sample_rate=tag.samplerate, channels=tag.channels)


def plan_boundaries(duration_s: float, max_part_seconds: float, min_parts: int = 1) -> list[tuple[float, float]]:
    """Equal parts, each at most ``max_part_seconds`` long: [(offset, length), ...]."""
    n = max(min_parts, math.ceil(duration_s / max_part_seconds))
    length = duration_s / n
    return [(i * length, length if i < n - 1 else duration_s - i * length) for i in range(n)]


def _ext80(b: bytes) -> float:
    """An IEEE 754 80-bit extended float (AIFF sample rate)."""
    exponent = ((b[0] & 0x7F) << 8) | b[1]
    mantissa = int.from_bytes(b[2:10], "big")
    value = mantissa * 2.0 ** (exponent - 16383 - 63)
    return -value if b[0] & 0x80 else value


def _swap(pcm: bytes, width: int) -> bytes:
    """Big-endian samples to little-endian."""
    pcm = pcm[:len(pcm) - len(pcm) % width]
    out = bytearray(len(pcm))
    for i in range(width):
        out[i::width] = pcm[width - 1 - i::width]
    return bytes(out)


_SIGNED_TO_UNSIGNED = bytes((i + 128) & 0xFF for i in range(256))


def aiff_to_wav(data: bytes) -> bytes:
    """Uncompressed AIFF (or AIFF-C 'NONE' / 'sowt') as WAV: same samples, re-wrapped."""
    if data[:4] != b"FORM" or data[8:12] not in (b"AIFF", b"AIFC"):
        raise UnsupportedAudio("not an AIFF file")
    comm = ssnd = None
    pos = 12
    while pos + 8 <= len(data):
        cid, size = data[pos:pos + 4], struct.unpack(">I", data[pos + 4:pos + 8])[0]
        if cid == b"COMM":
            comm = data[pos + 8:pos + 8 + size]
        elif cid == b"SSND":
            ssnd = data[pos + 8:pos + 8 + size]
        pos += 8 + size + (size & 1)
    if comm is None or ssnd is None:
        raise UnsupportedAudio("AIFF without COMM or SSND chunk")
    channels, frames, bits = struct.unpack(">hIh", comm[:8])
    rate = round(_ext80(comm[8:18]))
    little = False
    if data[8:12] == b"AIFC":
        compression = comm[18:22]
        if compression == b"sowt":
            little = True
        elif compression != b"NONE":
            raise UnsupportedAudio(f"compressed AIFF-C ({compression.decode('latin-1')})")
    width = (bits + 7) // 8
    offset = struct.unpack(">I", ssnd[:4])[0]
    pcm = ssnd[8 + offset:8 + offset + frames * channels * width]
    if width == 1:
        pcm = pcm.translate(_SIGNED_TO_UNSIGNED)  # AIFF 8-bit is signed, WAV 8-bit unsigned
    elif not little:
        pcm = _swap(pcm, width)
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(channels)
        w.setsampwidth(width)
        w.setframerate(rate)
        w.writeframes(pcm)
    return buf.getvalue()


def split_wav(wav: bytes, n: int) -> list[tuple[float, float, bytes]]:
    """``n`` equal WAV parts, cut on frame boundaries: [(offset_s, duration_s, bytes), ...].
    Raises ``wave.Error`` for WAV that isn't PCM (float, ADPCM, ...)."""
    with wave.open(io.BytesIO(wav)) as r:
        params = r.getparams()
        frames = r.readframes(r.getnframes())
    frame_width = params.sampwidth * params.nchannels
    total = len(frames) // frame_width
    per = math.ceil(total / n)
    out = []
    for i in range(n):
        a, b = i * per, min(total, (i + 1) * per)
        buf = io.BytesIO()
        with wave.open(buf, "wb") as w:
            w.setnchannels(params.nchannels)
            w.setsampwidth(params.sampwidth)
            w.setframerate(params.framerate)
            w.writeframes(frames[a * frame_width:b * frame_width])
        out.append((a / params.framerate, (b - a) / params.framerate, buf.getvalue()))
    return out


def prepare_audio(row: dict, data: bytes, root_path: str, out_dir: str,
                  max_part_seconds: float = DEFAULT_MAX_PART_SECONDS) -> AudioPlan:
    """Decide and, for transcodes and splits, produce the WAV files as manifest
    children of the audio file. ``row`` is its manifest row (``file_id``,
    ``root_file_id``, ``depth``, ``member_path``, ``path``, ``ext`` from the content,
    ``size_bytes``); ``root_path`` is the top-level file's path (the audio file, or the
    email it came from), for stable child ids."""
    max_part_seconds = min(max_part_seconds, MAX_CALL_SECONDS)
    ext = (row.get("ext") or "").lower()
    ext = "aiff" if ext == "aif" else ext
    try:
        info = probe(data)
    except Exception as e:  # unreadable headers: recorded on the plan and the manifest row, not raised
        if ext not in SUPPORTED_EXTS | PCM_EXTS:
            return AudioPlan(action=ACTION_UNSUPPORTED_FORMAT, info=None, error=_format_gap(ext))
        return AudioPlan(action=ACTION_ERROR, info=None, error=f"{type(e).__name__}: {e}")

    if info.duration_s < MIN_SECONDS:
        return AudioPlan(action=ACTION_TOO_SHORT, info=info,
                         error=f"{info.duration_s:.3f} s of audio is too short to transcribe")

    size = row.get("size_bytes") or len(data)
    # Compressed audio can't be split here, so it's held to ai_transcribe's real limit (1 hour / 512 MB).
    # WAV can be split, so it's split at max_part_seconds, which keeps a margin under that limit.
    limit = max_part_seconds if ext in PCM_EXTS else MAX_CALL_SECONDS
    over = info.duration_s > limit or size > MAX_CALL_BYTES
    if ext in SUPPORTED_EXTS and not over:
        return AudioPlan(action=ACTION_DIRECT, info=info, parts=[Part(row["file_id"], 0, 0.0, info.duration_s, row["path"])])
    if ext not in PCM_EXTS:
        if ext in SUPPORTED_EXTS:
            return AudioPlan(action=ACTION_OVER_LIMIT, info=info, error=(
                f"{info.duration_s / 60:.1f} min / {size / 2**20:.0f} MB of {ext} is over ai_transcribe's 1 hour / "
                "512 MB per call; splitting compressed audio needs re-encoding (an FFmpeg-based library)"))
        return AudioPlan(action=ACTION_UNSUPPORTED_FORMAT, info=info, error=_format_gap(ext))

    try:
        wav = aiff_to_wav(data) if ext == "aiff" else data
        # A WAV gets here only when it's over a limit, so n >= 2; an AIFF in limits gives one piece.
        pieces = split_wav(wav, max(math.ceil(info.duration_s / max_part_seconds), math.ceil(len(wav) / MAX_PART_BYTES), 1))
    except UnsupportedAudio as e:  # compressed AIFF-C: needs a codec library
        return AudioPlan(action=ACTION_UNSUPPORTED_FORMAT, info=info, error=str(e))
    except wave.Error as e:  # WAV that isn't PCM (float, ADPCM): can't be split without a codec
        return AudioPlan(action=ACTION_OVER_LIMIT, info=info, error=f"{type(e).__name__}: {e}")
    except Exception as e:  # truncated or corrupt file: recorded, not raised
        return AudioPlan(action=ACTION_ERROR, info=info, error=f"{type(e).__name__}: {e}")

    action = ACTION_SPLIT if len(pieces) > 1 else ACTION_TRANSCODE
    plan = AudioPlan(action=action, info=info)
    prefix = f"{row['member_path']}/" if row["member_path"] else ""
    for i, (offset, length, blob) in enumerate(pieces):
        name = "transcoded.wav" if action == ACTION_TRANSCODE else f"part-{i + 1:02d}.wav"
        member = f"{prefix}audio/{name}"
        fid = make_file_id(root_path, member)
        path = f"{out_dir.rstrip('/')}/{row['root_file_id']}/{fid}/{name}"
        plan.parts.append(Part(fid, i, round(offset, 3), round(length, 3), path))
        plan.children.append((
            ManifestRow(
                file_id=fid, root_file_id=row["root_file_id"], parent_file_id=row["file_id"],
                depth=row["depth"] + 1, member_path=member, path=path, file_name=name, ext="wav",
                mime_type="audio/wav", size_bytes=len(blob), route=ROUTE_TRANSCRIBE,
                content_sha256=sha256(blob),
                source_meta={"part_of": row["file_id"], "part_index": i, "offset_s": round(offset, 3),
                             "duration_s": round(length, 3), "action": action, "source_codec": info.codec},
            ),
            blob,
        ))
    return plan


def _format_gap(ext: str) -> str:
    return (f"{ext or 'this format'} isn't accepted by ai_transcribe (MP3, WAV, FLAC, Opus, M4A); "
            "converting it needs an audio codec library (e.g. FFmpeg)")


def plan_record(row: dict, plan: AudioPlan) -> dict:
    """A row for the ``audio_files`` table (see PLAN_COLUMNS)."""
    info = plan.info or AudioInfo(None, None, None, None)
    return {
        "file_id": row["file_id"], "root_file_id": row["root_file_id"], "path": row["path"],
        "ext": row.get("ext"), "codec": info.codec, "duration_s": info.duration_s,
        "sample_rate": info.sample_rate, "channels": info.channels, "size_bytes": row.get("size_bytes"),
        "action": plan.action, "parts": [asdict(p) for p in plan.parts], "error": plan.error,
        "content_sha256": row.get("content_sha256"), "processor_version": PROCESSOR_VERSION,
    }
