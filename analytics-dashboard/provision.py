"""Create or update the IL-11 charts and dashboard via Superset's REST API."""

import json
import os
from http.cookiejar import CookieJar
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import HTTPCookieProcessor, Request, build_opener

BASE_URL = "http://127.0.0.1:8088"
SLUG = "il11-mobile-analytics"
DATABASE = "IL-11 Gold analytics"


class Superset:
    def __init__(self):
        self.opener = build_opener(HTTPCookieProcessor(CookieJar()))
        self.headers = {"Content-Type": "application/json", "Referer": BASE_URL + "/"}
        login = self.request(
            "POST",
            "security/login",
            {
                "username": "admin",
                "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                "provider": "db",
            },
        )
        self.headers["Authorization"] = f"Bearer {login['access_token']}"
        self.headers["X-CSRFToken"] = self.request("GET", "security/csrf_token/")["result"]

    def request(self, method, path, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        request = Request(
            f"{BASE_URL}/api/v1/{path}", data=data, headers=self.headers, method=method
        )
        try:
            with self.opener.open(request, timeout=60) as response:
                return json.load(response)
        except HTTPError as error:
            raise RuntimeError(f"Superset {method} {path} returned HTTP {error.code}.") from error

    def find(self, resource, field, value):
        query = json.dumps({"filters": [{"col": field, "opr": "eq", "value": value}]})
        result = self.request("GET", f"{resource}/?{urlencode({'q': query})}")["result"]
        return result[0]["id"] if result else None

    def ensure(self, resource, field, value, payload, *, update=False):
        existing = self.find(resource, field, value)
        if existing is None:
            return self.request("POST", f"{resource}/", payload)["id"]
        if update:
            self.request("PUT", f"{resource}/{existing}", payload)
        return existing


def aggregate(column, label, operator="SUM"):
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column},
        "aggregate": operator,
        "label": label,
        "optionName": column,
        "hasCustomLabel": True,
    }


def time_series(column, grain):
    return {
        "viz_type": "echarts_timeseries_line",
        "x_axis": column,
        "granularity_sqla": column,
        "time_grain_sqla": grain,
        "metrics": [aggregate("active_users", "Active users", "MAX")],
        "show_legend": False,
        "row_limit": 10000,
    }


def table(*columns, sort_by=None):
    return {
        "viz_type": "table",
        "query_mode": "raw",
        "all_columns": columns,
        "order_by_cols": [json.dumps([sort_by, False])] if sort_by else [],
        "include_search": True,
        "page_length": 10,
        "row_limit": 10000,
    }


def dashboard_layout(title, charts):
    rows = [charts[index : index + 2] for index in range(0, len(charts), 2)]
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {
            "id": "GRID_ID",
            "type": "GRID",
            "parents": ["ROOT_ID"],
            "children": [],
        },
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}},
    }
    for index, row in enumerate(rows):
        row_id = f"ROW-{index}"
        layout["GRID_ID"]["children"].append(row_id)
        layout[row_id] = {
            "id": row_id,
            "type": "ROW",
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for chart_id, name in row:
            chart_key = f"CHART-{chart_id}"
            layout[row_id]["children"].append(chart_key)
            layout[chart_key] = {
                "id": chart_key,
                "type": "CHART",
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": chart_id,
                    "sliceName": name,
                    "height": 46,
                    "width": 12 if len(row) == 1 else 6,
                },
            }
    return layout


def main():
    api = Superset()
    password = quote(os.environ["ANALYTICS_DB_PASSWORD"], safe="")
    database_id = api.ensure(
        "database",
        "database_name",
        DATABASE,
        {
            "database_name": DATABASE,
            "sqlalchemy_uri": f"postgresql+psycopg2://analytics:{password}@analytics-db/mobile_analytics",
            "allow_dml": False,
            "expose_in_sqllab": False,
        },
        update=True,
    )
    title = "IL-11 Mobile App Analytics"
    dashboard_id = api.ensure(
        "dashboard",
        "slug",
        SLUG,
        {
            "dashboard_title": title,
            "slug": SLUG,
            "published": True,
        },
    )
    screens = {
        "viz_type": "table",
        "query_mode": "aggregate",
        "groupby": ["screen"],
        "metrics": [aggregate("views", "Screen views")],
        "order_desc": True,
        "row_limit": 25,
    }
    specifications = (
        ("Daily active users", "daily_activity", time_series("event_date", "P1D")),
        ("Monthly active users", "monthly_activity", time_series("activity_month", "P1M")),
        ("Top screens", "screen_views", screens),
        (
            "Cohort retention",
            "cohort_retention",
            table(
                "cohort_date",
                "days_after_first_use",
                "cohort_users",
                "returning_users",
                "retention_pct",
                sort_by="cohort_date",
            ),
        ),
        (
            "Sessions and events by day",
            "daily_activity",
            table(
                "event_date",
                "sessions",
                "events",
                sort_by="event_date",
            ),
        ),
        (
            "Events by category",
            "event_categories",
            table(
                "event_date",
                "event_type",
                "events",
                sort_by="event_date",
            ),
        ),
        (
            "Active users by device",
            "device_activity",
            table(
                "event_date",
                "device",
                "active_users",
                sort_by="event_date",
            ),
        ),
        (
            "Churn model evaluation",
            "churn_evaluation",
            table(
                "evaluation_cutoff",
                "evaluation_users",
                "observed_churn_pct",
                "roc_auc",
                "pr_auc",
            ),
        ),
        (
            "User churn risk",
            "churn_risk",
            table(
                "user_id",
                "as_of",
                "last_activity",
                "churn_probability",
                "risk_level",
                sort_by="churn_probability",
            ),
        ),
    )
    charts = []
    datasets = {}
    for name, source, settings in specifications:
        if source not in datasets:
            datasets[source] = api.ensure(
                "dataset",
                "table_name",
                source,
                {
                    "database": database_id,
                    "schema": "public",
                    "table_name": source,
                },
            )
        dataset_id = datasets[source]
        name = f"IL-11 · {name}"
        params = dict(settings, datasource=f"{dataset_id}__table", time_range="No filter")
        chart_id = api.ensure(
            "chart",
            "slice_name",
            name,
            {
                "slice_name": name,
                "viz_type": params["viz_type"],
                "datasource_id": dataset_id,
                "datasource_type": "table",
                "params": json.dumps(params),
                "dashboards": [dashboard_id],
            },
            update=True,
        )
        charts.append((chart_id, name))
    api.request(
        "PUT",
        f"dashboard/{dashboard_id}",
        {
            "position_json": json.dumps(dashboard_layout(title, charts)),
            "published": True,
        },
    )
    print(f"Dashboard is ready at /superset/dashboard/{SLUG}/")


if __name__ == "__main__":
    main()
