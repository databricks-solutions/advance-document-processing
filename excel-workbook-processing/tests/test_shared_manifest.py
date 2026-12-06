"""Every preparation pattern ships the same manifest contract. Bundles only sync
their own folder, so each carries a copy; they must stay identical."""

from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
COPIES = [
    REPO / "email-unpack-attachments" / "bundle" / "src" / "manifest.py",
    REPO / "excel-workbook-processing" / "bundle" / "src" / "manifest.py",
    REPO / "skills" / "unpack-email-attachments" / "scripts" / "manifest.py",
    REPO / "skills" / "process-excel-workbooks" / "scripts" / "manifest.py",
    REPO / "audio-transcription" / "bundle" / "src" / "manifest.py",
    REPO / "skills" / "transcribe-audio" / "scripts" / "manifest.py",
]


def test_manifest_copies_are_identical():
    first = COPIES[0].read_bytes()
    drifted = [str(p.relative_to(REPO)) for p in COPIES[1:] if p.read_bytes() != first]
    assert not drifted, f"manifest.py drifted from {COPIES[0].relative_to(REPO)}: {drifted}"
