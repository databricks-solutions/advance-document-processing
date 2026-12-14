"""Check and summarize a user-provided extraction schema. Never converts it; forge does that."""
from __future__ import annotations

import csv
import io
import json
import shutil
from pathlib import Path

import yaml
from intake_engine import AnswerError

TEMPLATE_HEADER = ["doc_type", "field", "type", "description", "required", "example"]
TEMPLATE_ROWS = [
    ["w2", "employer_name", "string", "Employer name as printed in box c", "yes", "Acme Corp"],
    ["w2", "wages", "number", "Box 1 wages", "yes", "85000.00"],
    ["w2", "tax_year", "", "", "no", ""],
]
MAX_BYTES = 5 * 1024 * 1024


def write_template(path: Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(TEMPLATE_HEADER)
        w.writerows(TEMPLATE_ROWS)


def _read(path: Path) -> str:
    if not path.is_file():
        raise AnswerError(f"schema file not found: {path}")
    try:
        size = path.stat().st_size
        if size == 0:
            raise AnswerError(f"schema file is empty: {path}")
        if size > MAX_BYTES:
            raise AnswerError(f"schema file is over 5 MB: {path}")
        raw = path.read_bytes()
    except OSError as e:
        raise AnswerError(f"cannot read schema file {path}: {e.strerror or e}") from None
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise AnswerError(f"schema file is not UTF-8 text: {path}") from None
    if not text.strip():
        raise AnswerError(f"schema file is empty: {path}")
    return text


def _result(fmt: str, doc_types, fields, mt, md, evidence: str) -> dict:
    return {"format": fmt, "doc_types": doc_types, "fields": fields,
            "missing_type": mt, "missing_description": md, "evidence": evidence}


def _counted(fmt: str, doc_types: int, fields: int, mt: int, md: int) -> dict:
    ev = (f"{fmt}: {doc_types} document types, {fields} fields; "
          f"{mt} missing a type, {md} missing a description")
    return _result(fmt, doc_types, fields, mt, md, ev)


def _csv(text: str) -> dict:
    reader = csv.DictReader(io.StringIO(text))
    cols = {c.strip() for c in reader.fieldnames or []}
    if not {"doc_type", "field"} <= cols:
        return _result("csv", None, None, None, None,
                       "csv: no doc_type and field columns, so it is passed to forge as given")
    docs, fields, mt, md = set(), 0, 0, 0
    for row in reader:
        row = {(k or "").strip(): (v or "").strip() for k, v in row.items() if k is not None}
        if not row.get("field"):
            continue
        docs.add(row.get("doc_type", ""))
        fields += 1
        mt += not row.get("type")
        md += not row.get("description")
    return _counted("csv", len(docs), fields, mt, md)


def _leaves(node) -> tuple[int, int, int]:
    """(leaf fields, missing type, missing description) below a schema node, through properties and items."""
    if not isinstance(node, dict):
        return 0, 0, 0
    kids = []
    if isinstance(node.get("properties"), dict):
        kids += list(node["properties"].values())
    items = node.get("items")
    if isinstance(items, dict) and (isinstance(items.get("properties"), dict) or isinstance(items.get("items"), dict)):
        kids.append(items)  # scalar items leave the array node itself as the leaf
    if not kids:
        return 1, int(not node.get("type")), int(not node.get("description"))
    n = mt = md = 0
    for k in kids:
        a, b, c = _leaves(k)
        n, mt, md = n + a, mt + b, md + c
    return n, mt, md


def _structured(fmt: str, text: str) -> dict:
    try:
        data = json.loads(text) if fmt == "json" else yaml.safe_load(text)
    except json.JSONDecodeError as e:
        raise AnswerError(f"invalid JSON at line {e.lineno}: {e.msg}") from None
    except yaml.YAMLError as e:
        mark = getattr(e, "problem_mark", None)
        where = f" at line {mark.line + 1}" if mark else ""
        raise AnswerError(f"invalid YAML{where}") from None
    if not isinstance(data, dict):
        raise AnswerError(f"{fmt} schema must be an object at the top level")
    docs = [data] if "properties" in data else [v for v in data.values() if isinstance(v, dict)]
    n = mt = md = 0
    for d in docs:
        a, b, c = _leaves(d)
        n, mt, md = n + a, mt + b, md + c
    return _counted(fmt, len(docs), n, mt, md)


def summarize_schema_file(path: Path) -> dict:
    path = Path(path)
    text = _read(path)
    ext = path.suffix.lower()
    if ext == ".csv":
        return _csv(text)
    if ext in (".json", ".yaml", ".yml"):
        return _structured("json" if ext == ".json" else "yaml", text)
    return _result(ext.lstrip(".") or "text", None, None, None, None,
                   f"{len(text.splitlines())} lines; forge reads this format")


def schema_target(src: Path) -> str:
    return f"inputs/provided_schema{Path(src).suffix.lower()}"


def copy_schema_file(project_dir: Path, src: Path, rel: str) -> None:
    dest = Path(project_dir) / rel
    try:
        if dest.exists() and dest.samefile(src):
            return  # re-answering with the stored copy: keep it
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dest)
    except OSError as e:
        raise AnswerError(f"cannot copy schema file to {rel}: {e.strerror or e}") from None


def resolve_schema_path(project_dir: Path, raw: str | Path) -> Path:
    """A relative path is read from the current directory, or else from the project (the stored copy)."""
    p = Path(raw)
    if p.is_absolute() or p.exists():
        return p
    return Path(project_dir) / p if (Path(project_dir) / p).exists() else p


def prepare_schema_file(project_dir: Path, raw: str | Path) -> tuple[Path, str, str]:
    """Check the file before anything is written: returns (source, stored path, evidence)."""
    src = resolve_schema_path(project_dir, raw)
    evidence = summarize_schema_file(src)["evidence"]  # a bad file raises here
    return src, schema_target(src), evidence


def commit_schema_file(project_dir: Path, src: Path, rel: str) -> None:
    """Copy the file in and remove a copy left from an earlier answer in another format."""
    copy_schema_file(project_dir, src, rel)
    keep = (Path(project_dir) / rel).name
    for old in (Path(project_dir) / "inputs").glob("provided_schema.*"):
        if old.name != keep:
            old.unlink()


def ingest_schema_file(project_dir: Path, src: Path) -> tuple[str, str]:
    src, rel, evidence = prepare_schema_file(project_dir, src)
    commit_schema_file(project_dir, src, rel)
    return rel, evidence


def schema_labels(path: Path) -> list[str] | None:
    """Document-type labels a schema file names (csv doc_type values, or the top-level keys of a JSON/YAML map of
    schemas); None when the file names none (a single schema, or a format we don't read)."""
    path = Path(path)
    text, ext = _read(path), path.suffix.lower()
    if ext == ".csv":
        reader = csv.DictReader(io.StringIO(text))
        if "doc_type" not in {c.strip() for c in reader.fieldnames or []}:
            return None
        rows = [{(k or "").strip(): (v or "").strip() for k, v in r.items() if k is not None} for r in reader]
        labels = [r["doc_type"] for r in rows if r.get("field") and r.get("doc_type")]
        return list(dict.fromkeys(labels)) or None
    if ext in (".json", ".yaml", ".yml"):
        data = json.loads(text) if ext == ".json" else yaml.safe_load(text)
        if not isinstance(data, dict) or "properties" in data:
            return None
        return [k for k, v in data.items() if isinstance(v, dict)] or None
    return None
