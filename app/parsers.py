import json
import re
from datetime import UTC, datetime
from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, Field, StringConstraints

Level = Literal["debug", "info", "warn", "error", "fatal"]
Text = Annotated[str, StringConstraints(min_length=1, pattern=r"\S")]
SEVERITY = ("fatal", "fatal", "fatal", "error", "warn", "info", "info", "debug")
SYSLOG = re.compile(
    r"<(\d{1,3})>[1-9]\d{0,2} (\S+) (\S+) (\S+) \S+ \S+ "
    r'(?:-|(?:\[(?:[^\]\\]|\\.)+\])+) (.+)', re.DOTALL
)
CLF = re.compile(
    r'\S+ \S+ \S+ \[([^\]]+)\] "([A-Z][A-Z0-9-]* (?:/[^\s"]*|\*|https?://[^\s"]+) '
    r'HTTP/(?:[0-9]\.[0-9]|[23]))" ([2-5]\d\d) (?:\d+|-)'
)
CLF_DATE = "%d/%b/%Y:%H:%M:%S %z"


def timestamp(value):
    if not isinstance(value, str) or "T" not in value:
        raise ValueError("invalid timestamp")
    parsed = datetime.fromisoformat(value)
    if not parsed.tzinfo or not 0 <= parsed.timestamp() < 2**32:
        raise ValueError("timestamp out of range")
    return parsed.astimezone(UTC).replace(microsecond=0)


Timestamp = Annotated[datetime, BeforeValidator(timestamp)]


class Log(BaseModel):
    created_at: Timestamp
    level: Level
    source: Text
    message: Text
    host: str = ""
    environment: str = "production"
    user_id: int = Field(0, strict=True, ge=0, lt=2**64)
    duration_ms: int = Field(0, strict=True, ge=0, lt=2**32)
    http_status_code: int = Field(0, strict=True, ge=0, lt=2**16)
    error_type: str = ""
    stack_trace: str = ""


def parse(payload):
    item = json.loads(payload)
    fmt, raw = item["format"], item["raw"]
    if not isinstance(raw, str):
        raise ValueError("invalid raw")
    if fmt == "json":
        log = Log.model_validate_json(raw)
    elif fmt == "syslog":
        match = SYSLOG.fullmatch(raw)
        if not match or int(match[1]) > 191:
            raise ValueError("invalid syslog")
        pri, date, host, source, message = match.groups()
        log = Log(created_at=date, level=SEVERITY[int(pri) % 8], message=message,
                  source=source if source != "-" else item["source"],
                  host=host if host != "-" else item.get("host", ""), environment=item["environment"])
    elif fmt == "clf":
        match = CLF.fullmatch(raw)
        if not match:
            raise ValueError("invalid clf")
        date, message, status = match.groups()
        level = "error" if status[0] == "5" else "warn" if status[0] == "4" else "info"
        log = Log(created_at=datetime.strptime(date, CLF_DATE).isoformat(), level=level,
                  message=message, source=item["source"], host=item.get("host", ""),
                  environment=item["environment"], http_status_code=int(status))
    else:
        raise ValueError("unknown format")
    return {**log.model_dump(mode="json"), "format": fmt}
