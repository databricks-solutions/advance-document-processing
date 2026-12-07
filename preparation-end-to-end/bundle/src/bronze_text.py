"""Text documents for Silver: one table for every ``route = 'text'`` file.

Email bodies, Excel Markdown, transcripts, and plain text files (loose or
attached) all become rows of ``text_documents`` with a ``kind``, so the Silver
steps (classification, extraction, ``ai_mask``) read text from one place.

Pure Python, no Spark: ``text_kind`` decides the kind; ``kind_sql`` is the same
rule as a SQL expression over the manifest's ``source_meta`` JSON.
"""

from __future__ import annotations

# source_meta key that marks a generated document -> kind (first match wins)
KIND_KEYS: list[tuple[str, str]] = [
    ("body_of", "email_body"),
    ("markdown_of", "excel_markdown"),
    ("transcript_of", "transcript"),
]
KIND_FILE = "text_file"  # a text file that arrived as is (loose or attached)

TEXT_COLUMNS: list[tuple[str, str]] = [
    ("file_id", "STRING"),
    ("root_file_id", "STRING"),
    ("parent_file_id", "STRING"),
    ("source_file_id", "STRING"),  # the email, workbook, or audio file the text came from
    ("kind", "STRING"),
    ("path", "STRING"),
    ("member_path", "STRING"),
    ("text", "STRING"),
    ("n_chars", "INT"),
    ("content_sha256", "STRING"),
    ("source_meta", "STRING"),
]
TEXT_DDL = ", ".join(f"{n} {t}" for n, t in TEXT_COLUMNS)


def text_kind(source_meta: dict | None) -> str:
    meta = source_meta or {}
    return next((kind for key, kind in KIND_KEYS if meta.get(key)), KIND_FILE)


def kind_sql(meta_col: str = "source_meta") -> str:
    """``text_kind`` as SQL over a JSON string column."""
    whens = " ".join(f"WHEN get_json_object({meta_col}, '$.{key}') IS NOT NULL THEN '{kind}'" for key, kind in KIND_KEYS)
    return f"CASE {whens} ELSE '{KIND_FILE}' END"


def source_sql(meta_col: str = "source_meta", parent_col: str = "parent_file_id") -> str:
    """The id of the file the text was made from (the parent, for text files)."""
    keys = ", ".join(f"get_json_object({meta_col}, '$.{key}')" for key, _ in KIND_KEYS)
    return f"coalesce({keys}, {parent_col})"
