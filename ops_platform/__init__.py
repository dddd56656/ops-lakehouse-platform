"""Unified real-time observability, lakehouse SCD2, transactional outbox, SSO/RBAC, and recommender platform."""

__all__ = [
    "__version__",
    "OpsDatabase",
    "OpsAuthService",
    "OpsPipelineService",
    "RecommenderService",
]

__version__ = "1.0.0"

from .auth import OpsAuthService
from .db import OpsDatabase
from .pipeline import OpsPipelineService
from .recommender import RecommenderService
