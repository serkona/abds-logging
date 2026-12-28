import socket
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated

from fastapi import FastAPI, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BeforeValidator, Field

from app import metrics, storage
from app.parsers import Level, Log, timestamp
from app.pipeline import BROKERS, Pipeline, envelope


def utc_timestamp(value):
    parsed = timestamp(value)
    if parsed.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
        raise ValueError("invalid UTC timestamp")
    return parsed


def page_integer(value):
    if isinstance(value, str) and not value.isdecimal():
        raise ValueError("expected an integer")
    return value


UtcTimestamp = Annotated[datetime, BeforeValidator(utc_timestamp)]


class HttpLog(Log):
    created_at: UtcTimestamp


@asynccontextmanager
async def lifespan(app):
    pipeline = Pipeline()
    app.state.pipeline = pipeline
    for thread in pipeline.threads:
        thread.start()
    yield
    pipeline.stopped.set()
    for thread in pipeline.threads:
        thread.join(timeout=5)


app = FastAPI(title="Logs", lifespan=lifespan)


@app.middleware("http")
async def measure(request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    if route and route.path != "/metrics":
        metrics.requests.labels(request.method, route.path, response.status_code).inc()
        metrics.latency.labels(request.method, route.path).observe(time.perf_counter() - start)
    return response


@app.exception_handler(RequestValidationError)
async def invalid(request, exc):
    errors = exc.errors()
    field = next((e["loc"][-1] for e in errors if len(e["loc"]) > 2), errors[0]["loc"][-1])
    if field in ("HttpLog", "list[HttpLog]") or not isinstance(field, str):
        field = "body"
    return JSONResponse({"message": f'invalid "{field}" field'}, status_code=400)


@app.get("/ping", response_class=Response)
def ping():
    return Response()


@app.post("/logs", status_code=202, response_class=Response)
def accept(request: Request, body: HttpLog | Annotated[list[HttpLog], Field(min_length=1, max_length=1000)]):
    entries = body if isinstance(body, list) else [body]
    request.app.state.pipeline.submit([envelope(entry.model_dump_json()) for entry in entries])
    return Response(status_code=202)


@app.get("/logs/search")
def search(level: Level | None = None, source: str | None = None,
           start: Annotated[UtcTimestamp | None, Query(alias="from")] = None,
           end: Annotated[UtcTimestamp | None, Query(alias="to")] = None,
           q: str | None = None,
           limit: Annotated[int, Query(ge=1, le=1000), BeforeValidator(page_integer)] = 100,
           offset: Annotated[int, Query(ge=0), BeforeValidator(page_integer)] = 0):
    if start and end and start > end:
        return JSONResponse({"message": "from must not exceed to"}, status_code=400)
    return storage.search(level, source, start, end, q, limit, offset)


@app.get("/metrics", include_in_schema=False)
def monitoring():
    for address in BROKERS.split(","):
        host, port = address.split(":")
        try:
            with socket.create_connection((host, int(port)), timeout=0.3):
                metrics.broker.labels(host).set(1)
        except OSError:
            metrics.broker.labels(host).set(0)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
