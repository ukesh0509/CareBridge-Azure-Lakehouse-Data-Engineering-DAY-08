# CareBridge – Metadata-Driven Ingestion

Local Python equivalent of an Azure Data Factory ingestion pipeline.

## Expected layout
Keep the seven supplied source files (`patients.csv`, `appointments.csv`, `visits.csv`,
`billing.csv`, `payments.csv`, `clinics.csv`, `cdc_changes.json`) in the project root.
This package supplies `src/`, `config/`, `tests/`, and `docs/`.

## Run
```powershell
python -m pip install -r requirements.txt
python src/ingestion.py --source all --mode incremental
python src/ingestion.py --source all --mode incremental
pytest -q
```

## Failure injection
```powershell
python src/ingestion.py --source patients --mode incremental --fail-after-write
```
The injected failure happens before watermark commit. Check `data/state/watermarks.json`.

## Status
Local simulation only. No Azure services are deployed by this code.
