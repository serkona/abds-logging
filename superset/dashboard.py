import json
import os
from urllib.parse import quote

from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db, security_manager
    from superset.connectors.sqla.models import SqlaTable, TableColumn
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice


def dataset(database, name, columns):
    table = db.session.query(SqlaTable).filter_by(database=database, table_name=name).one_or_none()
    if not table:
        table = SqlaTable(database=database, table_name=name, schema=os.environ["CLICKHOUSE_DATABASE"],
                          main_dttm_col="hour")
        for column in columns.split():
            kind = "DateTime" if column in ("hour", "last_seen") else "UInt64" if column.endswith("_count") else "String"
            table.columns.append(TableColumn(column_name=column, type=kind, is_dttm=kind == "DateTime"))
        db.session.add(table)
        db.session.flush()
    return table


def metric(column, label, aggregate="SUM"):
    return {"expressionType": "SIMPLE", "aggregate": aggregate, "column": {"column_name": column},
            "label": label, "hasCustomLabel": True, "optionName": f"metric_{column}"}


def chart(table, title, kind, **settings):
    item = db.session.query(Slice).filter_by(slice_name=title).one_or_none()
    if not item:
        item = Slice(slice_name=title, datasource_id=table.id, datasource_type="table")
        db.session.add(item)
    item.viz_type = kind
    item.params = json.dumps({
        "viz_type": kind, "datasource": f"{table.id}__table", "color_scheme": "supersetColors",
        "adhoc_filters": [], "row_limit": 10000, "time_range": "No filter", **settings
    })
    db.session.flush()
    return item


def layout(rows):
    grid = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }
    for i, row in enumerate(rows):
        key = f"ROW-{i}"
        grid["GRID_ID"]["children"].append(key)
        grid[key] = {"id": key, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"],
                     "children": [], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for item, width in row:
            name = f"CHART-{item.id}"
            grid[key]["children"].append(name)
            grid[name] = {
                "id": name, "type": "CHART", "children": [], "parents": ["ROOT_ID", "GRID_ID", key],
                "meta": {"chartId": item.id, "sliceName": item.slice_name, "width": width, "height": 42 if i == 1 else 34},
            }
    return json.dumps(grid)


def init():
    env = os.environ
    owner = security_manager.find_user(username=env["SUPERSET_USER"])
    if not owner:
        owner = security_manager.add_user(env["SUPERSET_USER"], "Admin", "User", "admin@example.org",
                                          security_manager.find_role("Admin"), env["SUPERSET_PASSWORD"])

    database = db.session.query(Database).filter_by(database_name="ClickHouse").one_or_none()
    if not database:
        database = Database(database_name="ClickHouse")
        db.session.add(database)
    database.set_sqlalchemy_uri(
        f"clickhousedb://{env['CLICKHOUSE_USER']}:{quote(env['CLICKHOUSE_PASSWORD'], safe='')}@"
        f"{env['CLICKHOUSE_HOST']}:{env['CLICKHOUSE_HTTP_PORT']}/{env['CLICKHOUSE_DATABASE']}"
        "?prefer_column_name_to_alias=1"
    )
    db.session.flush()

    time = dataset(database, "mart_logs_by_time_dist", "hour level log_count")
    stats = dataset(database, "mart_source_stats_dist", "hour source log_count error_count last_seen")
    types = dataset(database, "mart_error_types_dist", "hour error_type source error_count")
    logs = metric("log_count", "Записей")
    errors = metric("error_count", "Ошибок")
    seen = metric("last_seen", "Последняя запись", "MAX")
    recent = {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "hour >= now() - INTERVAL 24 HOUR"}
    named = {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "error_type != ''"}
    silent = {"expressionType": "SQL", "clause": "HAVING", "sqlExpression": "max(last_seen) < now() - INTERVAL 1 HOUR"}

    activity = chart(time, "Записи по дням", "echarts_area", metrics=[logs], x_axis="hour",
                     time_grain_sqla="P1D", groupby=[], show_legend=False)
    levels = chart(time, "Уровни", "pie", metric=logs, groupby=["level"], donut=True, show_labels=True)
    top = chart(stats, "Топ-10 сервисов", "echarts_timeseries_bar", metrics=[logs], x_axis="source",
                groupby=[], row_limit=10, order_desc=True, orientation="horizontal", show_legend=False,
                x_axis_sort="sum", x_axis_sort_asc=False, show_value=True)
    kinds = chart(types, "Топ-3 типов ошибок", "table", metrics=[errors], groupby=["error_type"],
                  row_limit=3, order_desc=True, adhoc_filters=[named])
    by_service = chart(types, "Топ-3 ошибок по сервисам", "table", metrics=[errors],
                       groupby=["source", "error_type"], row_limit=3, order_desc=True, adhoc_filters=[named])
    spike = chart(stats, "Ошибки по сервисам за сутки", "echarts_timeseries_line", x_axis="hour",
                  metrics=[errors], groupby=["source"], time_grain_sqla="PT1H", adhoc_filters=[recent],
                  show_legend=True, markerEnabled=True)
    dead = chart(stats, "Нет записей больше часа", "table", metrics=[seen], groupby=["source"],
                 adhoc_filters=[silent])
    rows = [[(activity, 8), (levels, 4)], [(top, 4), (kinds, 4), (by_service, 4)], [(spike, 8), (dead, 4)]]
    dashboard = db.session.query(Dashboard).filter_by(slug="logs").one_or_none()
    if not dashboard:
        dashboard = Dashboard(dashboard_title="Logs", slug="logs", published=True)
        db.session.add(dashboard)
    dashboard.owners = [owner]
    dashboard.slices = [item for row in rows for item, width in row]
    dashboard.position_json = layout(rows)
    dashboard.json_metadata = json.dumps({"refresh_frequency": 30})
    db.session.commit()


with app.app_context():
    init()
