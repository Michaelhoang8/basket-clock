"""Small, Spark-free helpers shared by model training and inference."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
import tempfile


ROOT = Path(os.environ.get("PIPELINE_ROOT", Path(__file__).resolve().parents[3]))
DEFAULT_MODELS_DIR = ROOT / "part3" / "models"


def atomic_json(path: Path, value: dict) -> None:
    """Publish a fully written JSON file using a same-filesystem replacement."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=".pending-", delete=False
        ) as stream:
            temporary = Path(stream.name)
            json.dump(value, stream, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def latest_model(models_dir: Path | str = DEFAULT_MODELS_DIR) -> tuple[dict, Path]:
    """Read the pointer once so inference always uses one immutable version."""
    root = Path(models_dir).resolve()
    pointer = root / "latest.json"
    if not pointer.is_file():
        raise FileNotFoundError("No trained model is available. Run train.py first.")
    metadata = json.loads(pointer.read_text(encoding="utf-8"))
    model_path = (root / metadata["model_path"]).resolve()
    if not model_path.is_relative_to(root) or not model_path.is_dir():
        raise ValueError("The latest model pointer does not identify a valid saved model.")
    categories = metadata.get("categories", [])
    if not categories or len(categories) != len(set(categories)):
        raise ValueError("The saved model does not have a valid category vocabulary.")
    return metadata, model_path


def validate_request(day: int, hour: int, category: str) -> tuple[int, int, str]:
    if isinstance(day, bool) or not isinstance(day, int) or not 0 <= day <= 6:
        raise ValueError("day_of_week must be an integer between 0 and 6.")
    if isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 23:
        raise ValueError("hour_of_day must be an integer between 0 and 23.")
    if not isinstance(category, str) or not category.strip() or any(ord(char) < 32 for char in category):
        raise ValueError("category must be a nonempty category name without control characters.")
    return day, hour, category


def prediction_key(day: int, hour: int, category: str) -> str:
    validate_request(day, hour, category)
    return f"{day}:{hour}:{category}"


def prediction_value(value: float | str) -> float:
    prediction = float(value)
    if not math.isfinite(prediction):
        raise ValueError("The prediction is not a finite number.")
    return max(0.0, prediction)
