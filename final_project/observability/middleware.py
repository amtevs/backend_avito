from time import perf_counter

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from observability.metrics import (
    HTTP_IN_FLIGHT_REQUESTS,
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_TOTAL,
)


class PrometheusMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        if request.url.path in ("/metrics", "/health/live", "/health/ready"):
            return await call_next(request)

        started = perf_counter()
        status = 500
        HTTP_IN_FLIGHT_REQUESTS.inc()
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            path = getattr(route, "path", "unmatched")
            HTTP_REQUESTS_TOTAL.labels(request.method, path, str(status)).inc()
            HTTP_REQUEST_DURATION_SECONDS.labels(request.method, path).observe(perf_counter() - started)
            HTTP_IN_FLIGHT_REQUESTS.dec()
