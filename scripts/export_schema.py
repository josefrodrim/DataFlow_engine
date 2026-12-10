"""Export the pipeline JSON Schema to configs/pipeline.schema.json.

Editors (e.g. VS Code with the YAML extension) can use it for autocompletion:

    # yaml-language-server: $schema=../../configs/pipeline.schema.json
"""

from __future__ import annotations

import json
from pathlib import Path

from dataflow.config import PipelineConfig

TARGET = Path(__file__).resolve().parents[1] / "configs" / "pipeline.schema.json"


def main() -> None:
    schema = PipelineConfig.model_json_schema()
    schema["title"] = "DataFlow Engine pipeline"
    TARGET.write_text(json.dumps(schema, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {TARGET}")


if __name__ == "__main__":
    main()
