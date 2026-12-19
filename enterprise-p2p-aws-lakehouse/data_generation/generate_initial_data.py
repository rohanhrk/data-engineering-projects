"""CLI: python -m data_generation.generate_initial_data --output /path/to/dataset."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from data_generation.generators import generate_dataset


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate the deterministic synthetic P2P dataset")
    parser.add_argument(
        "--config", type=Path, default=Path(__file__).with_name("config") / "default.json"
    )
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    manifest = generate_dataset(arguments.config, arguments.output)
    print(
        json.dumps(
            {
                "manifest": str(arguments.output / "manifest.json"),
                "total_rows": manifest["total_rows"],
                "tables": len(manifest["tables"]),
            }
        )
    )


if __name__ == "__main__":
    main()
