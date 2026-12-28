import json
import os

import requests

URL = f"http://{os.environ['CLICKHOUSE_HOST']}:{os.environ['CLICKHOUSE_HTTP_PORT']}"
AUTH = (os.environ["CLICKHOUSE_USER"], os.environ["CLICKHOUSE_PASSWORD"])
DATABASE = os.environ["CLICKHOUSE_DATABASE"]


def query(sql, **params):
    response = requests.post(URL, data=sql.encode(), auth=AUTH, timeout=30, params={
        "database": DATABASE, "date_time_input_format": "best_effort",
        "date_time_output_format": "iso", "output_format_json_quote_64bit_integers": 0,
        "input_format_defaults_for_omitted_fields": 1, **params,
    })
    response.raise_for_status()
    return response


def insert(rows, batch_id):
    data = "\n".join(json.dumps(row, ensure_ascii=False) for row in rows)
    query("INSERT INTO logs_dist FORMAT JSONEachRow\n" + data, insert_deduplication_token=batch_id)


def search(level, source, start, end, q, limit, offset):
    filters = []
    params = {}
    for value, key, clause in (
        (level, "level", "level = {level:String}"),
        (source, "source", "source = {source:String}"),
        (start, "start", "created_at >= {start:DateTime}"),
        (end, "end", "created_at <= {end:DateTime}"),
        (q, "q", "positionCaseInsensitiveUTF8(message, {q:String}) > 0"),
    ):
        if value is not None:
            filters.append(clause)
            params["param_" + key] = str(value).removesuffix("+00:00") if key in ("start", "end") else value
    where = " AND ".join(filters) or "1"
    result = query(f"""
        SELECT *, count() OVER () AS total FROM logs_dist WHERE {where}
        ORDER BY created_at DESC, id DESC
        LIMIT {limit} OFFSET {offset} FORMAT JSON
    """, **params).json()["data"]
    total = 0
    for row in result:
        total = row.pop("total")
    if not result and offset:
        total = int(query(f"SELECT count() FROM logs_dist WHERE {where}", **params).text)
    return {"total": total, "logs": result}
