"""Spark-specific wrappers around shared FinWatch feature engineering."""

from __future__ import annotations

import pandas as pd

# Import from the model package (pipeline_copy.py copied as pipeline.py in container)
from model import pipeline
from model.pipeline import PreprocessArtifacts


def engineer(pdf: pd.DataFrame) -> pd.DataFrame:
    """Apply standard feature engineering to a Pandas micro-batch.
    
    Args:
        pdf: Input DataFrame with raw transaction data
        
    Returns:
        DataFrame with engineered features added
    """
    return pipeline.engineer_features(pdf)


def build_feature_matrix(
    pdf: pd.DataFrame, artifacts: PreprocessArtifacts
) -> tuple:
    """Return (feature_matrix, artifacts, labels) for a Pandas micro-batch.
    
    Args:
        pdf: Input DataFrame with engineered features
        artifacts: Preprocessing artifacts (scaler, encoder)
        
    Returns:
        Tuple of (feature_matrix, artifacts, labels)
    """
    return pipeline.build_feature_matrix(pdf, artifacts=artifacts)