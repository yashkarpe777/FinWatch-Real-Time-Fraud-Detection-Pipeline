"""Training pipeline for FinWatch LightGBM fraud model."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import joblib
import lightgbm as lgb
import numpy as np
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score

from . import pipeline

DEFAULT_DATASET = Path("data/raw/transactions.csv")
DEFAULT_ARTIFACT_DIR = Path(
    os.environ.get("MODEL_ARTIFACT_DIR", "model/artifacts")
)
DEFAULT_ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dataset",
        type=Path,
        default=DEFAULT_DATASET,
        help="CSV file containing labeled transactions",
    )
    parser.add_argument(
        "--learning-rate",
        type=float,
        default=0.05,
        help="LightGBM learning rate",
    )
    parser.add_argument(
        "--n-estimators",
        type=int,
        default=400,
        help="Number of boosting iterations",
    )
    parser.add_argument(
        "--num-leaves",
        type=int,
        default=64,
        help="Number of leaves in each tree",
    )
    parser.add_argument(
        "--max-depth",
        type=int,
        default=-1,
        help="Max tree depth (-1 means no limit)",
    )
    parser.add_argument(
        "--test-split",
        type=float,
        default=0.2,
        help="Fraction reserved for validation",
    )
    parser.add_argument(
        "--artifact-dir",
        type=Path,
        default=DEFAULT_ARTIFACT_DIR,
        help="Directory to store model artifacts",
    )
    return parser.parse_args()


def train_model(args: argparse.Namespace) -> None:
    dataset = pipeline.load_dataset(args.dataset)
    enriched = pipeline.engineer_features(dataset)
    feature_matrix, artifacts, labels = pipeline.build_feature_matrix(enriched)

    split_idx = int(len(feature_matrix) * (1 - args.test_split))
    x_train, x_test = feature_matrix[:split_idx], feature_matrix[split_idx:]
    y_train, y_test = labels[:split_idx], labels[split_idx:]

    model = lgb.LGBMClassifier(
        objective="binary",
        boosting_type="gbdt",
        learning_rate=args.learning_rate,
        n_estimators=args.n_estimators,
        num_leaves=args.num_leaves,
        max_depth=args.max_depth,
        class_weight="balanced",
        subsample=0.8,
        colsample_bytree=0.8,
        n_jobs=-1,
    )
    model.fit(x_train, y_train)

    probs_array = model.predict_proba(x_test)
    try:
        probs = probs_array[:, 1]
    except:
        probs = np.array(probs_array)[:, 1]
    preds = (probs >= 0.5).astype(int)

    metrics = {
        "roc_auc": float(roc_auc_score(y_test, probs)),
        "classification_report": classification_report(
            y_test, preds, output_dict=True
        ),
        "confusion_matrix": confusion_matrix(y_test, preds).tolist(),
    }

    artifact_dir = args.artifact_dir
    artifact_dir.mkdir(parents=True, exist_ok=True)

    artifact_payload = {
        "model_path": str(artifact_dir / "model.pkl"),
        "preprocess_path": str(artifact_dir / "preprocess.pkl"),
        "feature_names_path": str(artifact_dir / "feature_list.json"),
        "metrics_path": str(artifact_dir / "metrics.json"),
    }

    joblib.dump(model, artifact_dir / "model.pkl")
    joblib.dump(artifacts, artifact_dir / "preprocess.pkl")
    with open(artifact_dir / "feature_list.json", "w", encoding="utf-8") as fp:
        json.dump(artifacts.feature_names, fp, indent=2)
    with open(artifact_dir / "metrics.json", "w", encoding="utf-8") as fp:
        json.dump(metrics, fp, indent=2)

    print("Training complete. Artifacts saved:")
    for name, path in artifact_payload.items():
        print(f"- {name}: {path}")

    print("\nValidation metrics:")
    print(f"ROC AUC: {metrics['roc_auc']:.4f}")
    print(
        classification_report(
            y_test, preds, target_names=["legit", "fraud"], digits=4
        )
    )


if __name__ == "__main__":
    cli_args = parse_args()
    train_model(cli_args)
