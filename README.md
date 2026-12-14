# Advanced Document Processing

Reference implementations for advanced document-processing pipelines on
Databricks — combining Unity Catalog, `ai_parse_document`, task-specific AI
Functions (`ai_classify`, `ai_extract`), vision LLMs, Auto Loader, and
Databricks Asset Bundles.

## Projects

| Project | Description |
|---|---|
| [`document-embedding-chart-analysis/`](./document-embedding-chart-analysis/) | End-to-end PDF **chart-analysis** pipeline. Parses PDFs with `ai_parse_document`, classifies and crops chart figures, runs a vision LLM on each chart, and splices the resulting insights back into a per-document gold table — ready for embedding/RAG. |
| [`document-page-classify-extraction/`](./document-page-classify-extraction/) | **Page-level classify-then-extract** pipeline. Splits a multi-document PDF packet into pages, classifies each page by document type with `ai_classify`, routes each to a type-specific `ai_extract` schema, and flattens the results into per-entity gold tables. Worked example: a residential mortgage loan file. |
| [`ai-extract-word-level-citation/`](./ai-extract-word-level-citation/) | **Word-level citation** pipeline. Parses PDFs with `ai_parse_document`, extracts fields with `ai_extract` 2.1 citations, then crops each cited element and uses **Tesseract OCR + string-matching** to localize every entity to word-level bounding boxes. Worked example: paystubs. |
| [`evaluation-harness/`](./evaluation-harness/) | **Evaluation recipe notebooks** (standalone, not a workflow). A data-prep front-end plus notebooks that profile `ai_parse_document` / `ai_extract` confidence distributions and score `ai_extract` against ground truth (flat fuzzy P/R/F1 and nested type-aware scoring) with `mlflow.genai.evaluate`. |
| [`parse-pdfs-with-large-num-of-pages/`](./parse-pdfs-with-large-num-of-pages/) | **Single recipe notebook** (standalone, not a workflow). Parses PDFs beyond `ai_parse_document`'s 500-page-per-call limit by routing long documents through chunked `pageRange` calls and stitching the result back into one uniform VARIANT — schema-compatible with the parse pipelines' bronze layer. |
| [`ai-search-knowledge-base-creation/`](./ai-search-knowledge-base-creation/) | **Insurance knowledge-base RAG-prep** pipeline. Parses insurance PDFs with `ai_parse_document`, classifies each document type with `ai_classify`, chunks with `ai_prep_search`, routes chunks by retrieval domain into two gold tables, and builds a Delta Sync **Vector Search** index per domain (reference / claims). Worked example: an adjuster/underwriter knowledge base. |
| [`combine-document-pages/`](./combine-document-pages/) | **Recipe notebooks** (standalone, not a workflow). Reassembles a document that arrived as separate single-page PDFs (split upstream) by parsing each page with `ai_parse_document` and stitching the results into one unified VARIANT — schema-compatible with the parse pipelines' bronze layer. Two variants: page order from the filename, or inferred from printed page numbers. |
| [`email-unpack-attachments/`](./email-unpack-attachments/) | **Preparation step for emails** (serverless batch DAB + illustration notebook). Unpacks `.eml` and Outlook `.msg` files deterministically, recursively through nested emails of either format, into a **prepared-file manifest**: a body document per email and one row per attachment, routed by content to `ai_parse_document`, Excel handling, `ai_transcribe`, or text. Keeps everything (inline images, quoted history, duplicates) and flags it for Silver. Worked example: an auto-claim inbox. |
| [`excel-workbook-processing/`](./excel-workbook-processing/) | **Excel workbooks** (serverless batch DAB + illustration notebook), since `ai_parse_document` doesn't read Excel. Profiles each workbook (openpyxl) to find the tables, forms, and notes on every sheet, reads each region with the **built-in Spark Excel reader** (exact values, one `dataAddress` per region), and renders forms and financial models as Markdown with cell references for `ai_extract`. Embedded images and charts are flagged as a gap with a recommendation (no Excel → PDF on serverless). Reads the shared prepared-file manifest, so workbooks extracted from emails are covered. |
| [`audio-transcription/`](./audio-transcription/) | **Audio with `ai_transcribe`** (serverless batch DAB + illustration notebook). Prepares each recording first (header checks, no codec library): transcribes supported formats as is, rewrites AIFF as WAV, splits WAV over the 1-hour / 512 MB limit into parts, and reports the formats and lengths it can't send as gaps, then stitches the diarized segments back onto the original timeline (speakers labelled per part). Writes transcripts and segments, and adds each transcript to the prepared-file manifest as text for the Silver steps. Worked example: claim calls and voicemails in English and Spanish, scored by word error rate. |
| [`preparation-end-to-end/`](./preparation-end-to-end/) | **One job from a landing folder to Bronze** (serverless DAB). Runs the email, Excel, and audio patterns, parses documents with `ai_parse_document`, collects every text document (email bodies, Excel Markdown, transcripts) into one table, and checks that every prepared file is accounted for |

The four pipelines each ship in two flavors — interactive **batch notebooks** and
a **Databricks Asset Bundle** (DAB). The chart-analysis and page-classify-extraction
bundles are **streaming** (Auto Loader + `Trigger.AvailableNow`, scheduled); the
word-level-citation and ai-search-knowledge-base-creation bundles are **batch** (manual
trigger). `evaluation-harness/`, `parse-pdfs-with-large-num-of-pages/`, and
`combine-document-pages/` are notebooks only. Each project's own `README.md`
covers its architecture, defaults, and quickstart.

## Repo layout

```
advance-document-processing/
├── document-embedding-chart-analysis/   # PDF chart-analysis pipeline (notebooks + streaming DAB)
├── document-page-classify-extraction/   # Page classify + extract pipeline (notebooks + streaming DAB)
├── ai-extract-word-level-citation/      # Word-level citation pipeline (notebooks + batch DAB)
├── evaluation-harness/                  # AI-function evaluation recipe notebooks
├── parse-pdfs-with-large-num-of-pages/  # Parse >500-page PDFs via chunked pageRange (recipe notebook)
├── ai-search-knowledge-base-creation/          # Parse→classify→prep→two vector indexes (notebooks + batch DAB)
├── combine-document-pages/              # Aggregate split single-page PDFs into one VARIANT (recipe notebooks)
├── email-unpack-attachments/            # Unpack .eml/.msg (nested) into a prepared-file manifest (batch DAB + notebook)
├── excel-workbook-processing/           # Profile + built-in Excel reader + Markdown for forms (batch DAB + notebook)
├── audio-transcription/                 # Prepare (convert/split/gaps) + ai_transcribe + stitch (batch DAB + notebook)
├── preparation-end-to-end/              # One job: landing folder -> manifest -> Bronze for every route (batch DAB)
├── skills/                              # Agent skills (Claude Code, Codex, Genie Code): SKILL.md + tested helpers
├── scripts/                             # Cross-project helper scripts
│   └── upload_pdfs.sh                   # Upload local PDFs to a UC Volume via the CLI
├── pyproject.toml                       # pytest config for the bundles' unit tests (uv run pytest)
├── .github/CODEOWNERS
├── LICENSE.md
├── NOTICE.md
└── SECURITY.md
```

The pipelines that extracted their bundle's pure helpers into importable modules
(`ai-extract-word-level-citation`, `document-page-classify-extraction`,
`ai-search-knowledge-base-creation`) carry a `tests/` folder; run the whole suite from
the repo root with `uv run pytest` (pure Python, no Databricks required).

Sample data under each project's `sample_data/` is synthetic (invented people and values).
The code that generated it isn't part of this repo; the files and their expected outputs are.

## Agent skills

`skills/` holds agent skills: a `SKILL.md` (frontmatter with `name` and `description` only) and
unit-tested helper scripts. For the three preparation skills, the scripts are byte-identical
copies of the pattern's `bundle/src/` (tests check). The same folders work in **Claude Code**,
**Codex**, and **Databricks Genie Code**.

| Skill | Use it for | Pattern |
|---|---|---|
| [`unpack-email-attachments`](skills/unpack-email-attachments/SKILL.md) | `.eml` / `.msg` emails, nested either way, into the prepared-file manifest | [email-unpack-attachments](email-unpack-attachments/) |
| [`process-excel-workbooks`](skills/process-excel-workbooks/SKILL.md) | Excel workbooks: profile regions, read with the built-in reader, Markdown for forms | [excel-workbook-processing](excel-workbook-processing/) |
| [`transcribe-audio`](skills/transcribe-audio/SKILL.md) | `ai_transcribe` with header checks, WAV splits, and reported gaps | [audio-transcription](audio-transcription/) |
| [`parse-large-pdfs`](skills/parse-large-pdfs/SKILL.md) | `ai_parse_document` on PDFs over 500 pages | standalone |
| [`analyze-extraction-confidence`](skills/analyze-extraction-confidence/SKILL.md) | Profiling and thresholding `ai_parse_document` / `ai_extract` confidence scores | standalone |
| [`crop-parsed-elements`](skills/crop-parsed-elements/SKILL.md) | Cropping figures and tables from parsed PDFs by bounding box | standalone |
| [`pipeline-intake`](skills/pipeline-intake/SKILL.md) | Requirements intake with a customer's technical team into a validated `spec.yaml`; the script picks every question | standalone |

**Install** the factory (these skills, with `pipeline-intake`) and the forge release it is tested with, from a release:

```bash
# Claude Code (default) or other agents (--tools claude,codex,...); --global for every project; --help for all options
bash <(curl -fsSL https://github.com/databricks-solutions/advance-document-processing/releases/download/v0.1.0-rc.1/install.sh)
```

- **Genie Code:** import [`install_genie_code.py`](https://github.com/databricks-solutions/advance-document-processing/releases/download/v0.1.0-rc.1/install_genie_code.py) into your workspace as a
  notebook and run it, with Action `plan`, then `install`.
- Both installers put these skills in your agent's skills folder, write `pipeline-intake/factory.json` (the forge
  release a new intake project pins), then run forge's own installer for that release, which adds forge, the
  Databricks base skills, and (locally) the Databricks MCP server.
- To check the installer before you run it, download it and compare its SHA-256 with the release's `SHA256SUMS`;
  it verifies everything it downloads after that.
- Only `intake.py` runs on your machine (`uv run`, which reads its dependencies from the script); every other
  skill's scripts run in Databricks.

**Developing the skills** from a checkout instead:

```bash
# Genie Code (workspace files; helpers are uploaded as files, not notebooks)
bash scripts/install_skills_to_genie_code.sh --profile <profile>               # /Users/<you>/.assistant/skills
bash scripts/install_skills_to_genie_code.sh --profile <profile> --workspace   # /Workspace/.assistant/skills (admins)

# Claude Code and Codex, for your own use: link the skill folders (edits in the repo apply at once)
for s in unpack-email-attachments process-excel-workbooks transcribe-audio; do
  ln -s "$PWD/skills/$s" ~/.claude/skills/$s
  ln -s "$PWD/skills/$s" ~/.codex/skills/$s
done
```

To share them in another repository or plugin, copy the folders instead of linking them. Each
skill's "Where the code runs" section says how its example runs from each harness: Genie Code
imports the installed scripts; Claude Code and Codex copy them into a bundle's `src/`.

## Prerequisites

- Databricks workspace with Unity Catalog, Serverless Jobs, and (for the
  ai-search-knowledge-base-creation pipeline) Vector Search enabled
- DBR **17.3+** (or serverless environment version **3+**) for `ai_parse_document`;
  serverless env **5** is recommended (used by the streaming bundles)
- DBR **18.2+** (serverless env **3+**) for `ai_extract` 2.1 with citations +
  confidence scores (page classify-extract and word-level-citation pipelines)
- DBR **18.2+** / serverless env **3+** for `ai_prep_search` (ai-search-knowledge-base-creation
  pipeline); env 5 is the recommended compute for all new batch bundles
- Databricks CLI **v0.205+** (the unified CLI) for `bundle` and `fs` commands
- A multimodal serving endpoint for chart analysis (default
  `databricks-claude-sonnet-4-5`) — required only by the chart-analysis project
- Tesseract OCR (pre-installed on DBR) for the word-level-citation pipeline
- `uv` + `pytest` for the bundles' unit tests (`uv run pytest` from the repo root;
  no Databricks needed). A judge serving endpoint (default
  `databricks-claude-sonnet-4-6`) for `evaluation-harness` recipes 03 & 04.
- `pypdf` (installed by the notebook) for `parse-pdfs-with-large-num-of-pages`
- `olefile` + `compressed-rtf` (installed by the job environment) for `email-unpack-attachments`
- `openpyxl` (installed by the job environment) for `excel-workbook-processing`; the built-in
  Excel reader needs DBR 17.1+ (verified on serverless environment v4)
- The **AI Transcribe** preview (enabled under Previews), a supported region, and serverless env
  **3+** for `audio-transcription`; `tinytag` is installed by the job environment

## How to get help

Databricks support doesn't cover this content. For questions or bugs, please
open a GitHub issue and the team will help on a best-effort basis.

## License

&copy; 2026 Databricks, Inc. All rights reserved. The source in this notebook is
provided subject to the Databricks License
[https://databricks.com/db-license-source]. All included or referenced third
party libraries are subject to the licenses set forth below.

| library | description | license | source |
|---|---|---|---|
| pillow | Image cropping in the chart and word-level pipelines | HPND | https://pypi.org/project/pillow/ |
| openai | OpenAI-compatible client for the Databricks serving endpoint | Apache 2.0 | https://pypi.org/project/openai/ |
| markdown | Render VLM markdown output in notebooks | BSD | https://pypi.org/project/markdown/ |
| pyyaml | Cross-notebook config exchange | MIT | https://pypi.org/project/pyyaml/ |
| pytesseract | Tesseract OCR wrapper (word-level pipeline) | Apache 2.0 | https://pypi.org/project/pytesseract/ |
| rapidfuzz | OCR/value string-matching (word-level pipeline) | MIT | https://pypi.org/project/rapidfuzz/ |
| mlflow | GenAI evaluation in the evaluation-harness | Apache 2.0 | https://pypi.org/project/mlflow/ |
| matplotlib | Confidence-distribution plots (evaluation-harness) | matplotlib (BSD-style) | https://pypi.org/project/matplotlib/ |
| pypdf | PDF page-count detection (large-PDF parse recipe) | BSD | https://pypi.org/project/pypdf/ |
| scipy | Optimal array matching in nested eval (evaluation-harness) | BSD | https://pypi.org/project/scipy/ |
| olefile | Read Outlook .msg compound files (email-unpack-attachments) | BSD | https://pypi.org/project/olefile/ |
| compressed-rtf | Decompress RTF bodies of .msg files (email-unpack-attachments) | MIT | https://pypi.org/project/compressed-rtf/ |
| openpyxl | Profile Excel workbooks (excel-workbook-processing) | MIT | https://pypi.org/project/openpyxl/ |
| xlsxwriter | Build workbooks with cached formula results in unit tests | BSD | https://pypi.org/project/XlsxWriter/ |
| tinytag | Read audio headers: duration, sample rate, channels (audio-transcription) | MIT | https://pypi.org/project/tinytag/ |
| jiwer | Word error rate for the audio sample checks | Apache 2.0 | https://pypi.org/project/jiwer/ |
