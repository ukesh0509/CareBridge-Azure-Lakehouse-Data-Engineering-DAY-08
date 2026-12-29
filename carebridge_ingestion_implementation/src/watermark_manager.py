"""Read/write watermarks safely. A watermark is committed only after data is written."""
import json
import os
from pathlib import Path

class WatermarkManager:
    def __init__(self, state_file):
        self.path = Path(state_file)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            self._save({"watermarks": {}})

    def _load(self):
        with self.path.open("r", encoding="utf-8") as f:
            return json.load(f)

    def _save(self, data):
        temp = self.path.with_suffix(self.path.suffix + ".tmp")
        with temp.open("w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(temp, self.path)

    def get(self, source_name):
        return self._load().get("watermarks", {}).get(source_name)

    def commit(self, source_name, value):
        data = self._load()
        data.setdefault("watermarks", {})[source_name] = value
        self._save(data)
