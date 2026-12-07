"""Small audio inputs for the unit tests, built with the standard library: a sine
tone as WAV or AIFF. Compressed formats (MP3, M4A) come from sample_data/landing."""

from __future__ import annotations

import io
import math
import struct
import wave
from array import array
from pathlib import Path

import pytest

SAMPLES = Path(__file__).resolve().parents[1] / "sample_data" / "landing"


def tone(seconds: float, rate: int = 22050, channels: int = 1) -> array:
    """16-bit samples of a 440 Hz tone, interleaved when stereo."""
    n = int(seconds * rate)
    one = [int(0.3 * 32767 * math.sin(2 * math.pi * 440 * i / rate)) for i in range(n)]
    return array("h", [s for s in one for _ in range(channels)])


def make_wav(seconds: float, rate: int = 22050, channels: int = 1) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(channels)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(tone(seconds, rate, channels).tobytes())
    return buf.getvalue()


def _ext80(rate: int) -> bytes:
    shift = 63 - (rate.bit_length() - 1)
    return (16383 + 63 - shift).to_bytes(2, "big") + (rate << shift).to_bytes(8, "big")


def make_aiff(seconds: float, rate: int = 22050, channels: int = 1, compression: bytes | None = None) -> bytes:
    """AIFF, or AIFF-C when ``compression`` is given (b"NONE", b"sowt", b"ulaw", ...)."""
    samples = tone(seconds, rate, channels)
    if compression != b"sowt":
        samples.byteswap()  # AIFF is big-endian; 'sowt' is little-endian
    pcm = samples.tobytes()
    frames = len(samples) // channels
    comm = struct.pack(">hIh", channels, frames, 16) + _ext80(rate)
    if compression is not None:
        comm += compression + b"\x00\x00"  # empty Pascal name, padded
    chunks = b"COMM" + struct.pack(">I", len(comm)) + comm
    chunks += b"SSND" + struct.pack(">III", len(pcm) + 8, 0, 0) + pcm
    form = b"AIFC" if compression is not None else b"AIFF"
    return b"FORM" + struct.pack(">I", 4 + len(chunks)) + form + chunks


@pytest.fixture
def audio():
    return {"wav": make_wav, "aiff": make_aiff}


@pytest.fixture
def sample():
    return lambda name: (SAMPLES / name).read_bytes()
