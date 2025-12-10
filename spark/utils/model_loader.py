"""Helpers to lazily load LightGBM model artifacts for Spark executors."""

from __future__ import annotations

from pathlib import Path
from threading import Lock
from typing import Tuple

import joblib

# Import from the model package (pipeline_copy.py copied as pipeline.py)
from model.pipeline import PreprocessArtifacts

# Container paths for model artifacts
MODEL_PATH = Path("/opt/spark/app/model/artifacts/model.pkl")
PREPROCESS_PATH = Path("/opt/spark/app/model/artifacts/preprocess.pkl")
FEATURE_LIST_PATH = Path("/opt/spark/app/model/artifacts/feature_list.json")

_MODEL = None
_PREPROCESS: PreprocessArtifacts | None = None
_FEATURE_NAMES: list[str] | None = None
_LOCK = Lock()


def load_artifacts(
    model_path: Path = MODEL_PATH,
    preprocess_path: Path = PREPROCESS_PATH,
    feature_list_path: Path = FEATURE_LIST_PATH,
) -> Tuple[object, PreprocessArtifacts, list[str]]:
    """Return loaded (model, preprocess_artifacts, feature_names) with caching."""

    global _MODEL, _PREPROCESS, _FEATURE_NAMES

    # Return cached if already loaded
    if _MODEL is not None and _PREPROCESS is not None and _FEATURE_NAMES is not None:
        return _MODEL, _PREPROCESS, _FEATURE_NAMES

    with _LOCK:
        # Load model
        if _MODEL is None:
            if not model_path.exists():
                raise FileNotFoundError(f"Model artifact missing at {model_path}")
            print(f"Loading model from {model_path}...")
            _MODEL = joblib.load(model_path)
            print("✅ Model loaded successfully!")

        # Load preprocessing artifacts
        if _PREPROCESS is None:
            if not preprocess_path.exists():
                raise FileNotFoundError(f"Preprocess artifact missing at {preprocess_path}")
            print(f"Loading preprocess artifacts from {preprocess_path}...")
            _PREPROCESS = joblib.load(preprocess_path)
            print("✅ Preprocess artifacts loaded successfully!")

        # Load feature names
        if _FEATURE_NAMES is None:
            if not feature_list_path.exists():
                raise FileNotFoundError(f"Feature list missing at {feature_list_path}")
            print(f"Loading feature list from {feature_list_path}...")
            _FEATURE_NAMES = _load_json_list(feature_list_path)
            print(f"✅ Feature list loaded successfully! ({len(_FEATURE_NAMES)} features)")

    print("============================================")
    print("All model artifacts loaded successfully!")
    print("============================================")
    return _MODEL, _PREPROCESS, _FEATURE_NAMES


def _load_json_list(path: Path) -> list[str]:
    """Load a JSON file containing a list of strings."""
    import json

    with open(path, "r", encoding="utf-8") as fp:
        data = json.load(fp)
    if not isinstance(data, list):
        raise ValueError(f"Feature list json must be a list, got {type(data)}")
    return [str(item) for item in data]