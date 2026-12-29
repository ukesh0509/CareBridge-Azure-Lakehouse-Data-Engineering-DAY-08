# CareBridge ingestion design

## Purpose
This local implementation demonstrates a reusable, metadata-driven ingestion pattern
corresponding to Azure Data Factory (ADF). It reads six CSV datasets and one CDC JSON file.

## Mapping to Azure
- Linked services: connections to ADLS Gen2 and source systems (design only in this local run).
- Datasets: parameterized source definitions in `config/source_metadata.json`.
- Pipeline parameters: source name and load mode (`--source`, `--mode`).
- Copy activity: `src/ingestion.py` reads and writes source records.
- Watermark: `data/state/watermarks.json`.
- Run ledger: `data/state/ingestion_ledger.json`.
- Retry/error branch: bounded retries and failed run records in `src/ingestion.py`.
- Landing/raw zones: `data/landing/` and `data/raw/`.

## Watermark safety
The raw batch is written before the watermark is committed. If writing fails, the watermark
is unchanged. The `--fail-after-write` switch is a failure-injection demonstration.

## Idempotency
A SHA-256 checksum is recorded per source. Re-running an unchanged full-load source in
incremental mode does not ingest it again. Batch files include unique run IDs.

## Important limitation
This is a reproducible local equivalent, not a deployed Azure Data Factory service.
Azure linked services, triggers, managed identity, ADLS ACLs and ADF Monitor require
a real Azure subscription and must be configured separately.
