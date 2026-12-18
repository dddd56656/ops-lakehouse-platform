"""Unified real-time observability, lakehouse SCD2, transactional outbox, SSO/RBAC, and recommender platform."""

__all__ = [
    "__version__",
    "OpsDatabase",
    "OpsAuthService",
    "OpsPipelineService",
    "GeoGISService",
    "InventorySagaService",
    "RecommenderService",
]

__version__ = "2.0.0"

from .auth import OpsAuthService
from .db import OpsDatabase
from .geo_gis import GeoGISService
from .pipeline import OpsPipelineService
from .recommender import RecommenderService
from .saga import InventorySagaService
