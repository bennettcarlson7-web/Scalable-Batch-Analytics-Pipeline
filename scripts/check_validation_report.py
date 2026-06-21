import json
import sys
from pathlib import Path

report = json.loads(Path(sys.argv[1]).read_text())
if not report.get("passed"):
    raise SystemExit(f"Validation failed: {report}")
print(f"Validation passed with {len(report.get('checks', []))} checks")
