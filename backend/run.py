from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Dict, Optional, Union

from app.input.resource_input import resource_input_layer
from app.output.resource_output import resource_output_layer
from app.process.history_store import ProcessHistoryStore
from app.process.normalizer import resource_process_layer


PROJECT_ROOT = Path(__file__).resolve().parent
PathValue = Union[str, Path]


def run(
    collection_config: PathValue = PROJECT_ROOT / "collection-config.json",
    output_dir: PathValue = PROJECT_ROOT / "outputs",
    history_file: PathValue = PROJECT_ROOT / "runtime" / "process-history.json",
    raw_output: Optional[PathValue] = None,
) -> Dict[str, dict]:
    """Run Input -> Process -> Output and return the three JSON payloads."""

    # 1. Input: collect live Kubernetes, exporter, and ICMP data.
    sensed_state = resource_input_layer.collect(Path(collection_config))
    history_store = ProcessHistoryStore(Path(history_file))
    try:
        # 2. Process: standardize fields and calculate snapshot/history metrics.
        processed_state = resource_process_layer.normalize(
            sensed_state,
            history_store=history_store,
        )

        # 3. Output: validate and write one self-contained batch directory.
        outputs = resource_output_layer.build_outputs(processed_state)
        payload = resource_output_layer.dump_outputs(outputs)
        batch_dir = resource_output_layer.write_outputs(outputs, Path(output_dir))
        if raw_output is not None:
            _write_sensed_state(sensed_state, batch_dir / Path(raw_output).name)
        history_store.commit()
        return payload
    except Exception:
        if raw_output is not None:
            _write_sensed_state(sensed_state, Path(raw_output))
        raise


def _write_sensed_state(sensed_state, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            sensed_state.model_dump(exclude_none=True),
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Run resource Input, Process, and Output in one command."
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=PROJECT_ROOT / "collection-config.json",
        help="Live collection configuration JSON.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=PROJECT_ROOT / "outputs",
        help="Directory for the three output JSON files.",
    )
    parser.add_argument(
        "--history-file",
        type=Path,
        default=PROJECT_ROOT / "runtime" / "process-history.json",
        help="Rolling 10-snapshot Process history JSON.",
    )
    parser.add_argument(
        "--raw-output",
        type=Path,
        help="Optional raw SensedResourceState JSON for troubleshooting.",
    )
    args = parser.parse_args()

    run(
        collection_config=args.config,
        output_dir=args.output_dir,
        history_file=args.history_file,
        raw_output=args.raw_output,
    )
    print(f"Pipeline completed. Output directory: {args.output_dir.resolve()}")
