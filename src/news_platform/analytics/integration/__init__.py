"""Transport-neutral preview. Deployments require a separate approval."""

from .analytics_service import AnalyticsService
from .contracts import PATHS, Reader, Request
from .dashboard_adapter import PAGES, page

__all__ = ["AnalyticsService", "PATHS", "Reader", "Request", "PAGES", "page"]
