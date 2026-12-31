"""
rizottoaria__lire_ozon

Ozon Seller API (кабинеты Анютина и Лире) в ClickHouse на 185, база lire. Раз в день в 00:00 UTC.
Кабинет подключается, когда в Airflow есть OZON_CLIENT_ID_<КАБИНЕТ> и OZON_API_KEY_<КАБИНЕТ>
(кладёт set_marketplace_keys.ps1).

- lire.oz_products       — товары: product_id, offer_id (артикул), sku FBO/FBS, баркоды, цены. Перезаливка.
- lire.oz_stock_daily    — остатки sku × склад Ozon на snapshot_at (/v1/analytics/stocks): доступно,
                           в пути, резерв, возвраты, брак и т.д.
- lire.oz_postings       — отправления FBO и FBS, строка = отправление × товар. Каждый прогон перечитываются
                           последние REFRESH_DAYS дней (статусы меняются), версия по _loaded_at.
- lire.oz_accruals       — начисления по дням (/v1/finance/accrual/by-day), строка = начисление × sku × вид.
                           Виды: type_id из lire.oz_accrual_types; для продаж — части комиссии
                           (component = sale_amount, commission, bonus, coinvestment, ...). Перечитываются
                           последние ACCRUAL_DAYS дней.
- lire.oz_supply_orders, lire.oz_supply_items — заявки на поставку FBO и их состав.

Креды: OZON_CLIENT_ID_*/OZON_API_KEY_*, CH_DBT_PASSWORD.
"""
from datetime import date, datetime, timedelta

from airflow.sdk import dag, task
from lire_alerts import on_task_failure

CH_URL = "http://clickhouse:8123/"
DB = "lire"
CABINETS = ("ANUTINA", "LIRE")
API = "https://api-seller.ozon.ru"
START_DATE = date(2026, 1, 1)
REFRESH_DAYS = 45
ACCRUAL_DAYS = 14
BUNDLES_PER_RUN = 300
SUPPLY_STATES = ["DATA_FILLING", "READY_TO_SUPPLY", "ACCEPTED_AT_SUPPLY_WAREHOUSE", "IN_TRANSIT",
                 "ACCEPTANCE_AT_STORAGE_WAREHOUSE", "REPORTS_CONFIRMATION_AWAITING", "REPORT_REJECTED",
                 "COMPLETED", "REJECTED_AT_SUPPLY_WAREHOUSE", "CANCELLED", "OVERDUE"]
FINAL_STATES = ("COMPLETED", "REJECTED_AT_SUPPLY_WAREHOUSE", "CANCELLED", "OVERDUE")

LOADED = "_loaded_at DateTime64(3, 'UTC') DEFAULT now64(3)"
UTC = "DateTime('UTC')"
STOCK_COLS = ["available_stock_count", "valid_stock_count", "waiting_docs_stock_count", "expiring_stock_count",
              "transit_defect_stock_count", "stock_defect_stock_count", "excess_stock_count", "other_stock_count",
              "requested_stock_count", "transit_stock_count", "return_from_customer_stock_count",
              "return_to_seller_stock_count", "outbound_pending_delivery", "inbound_replenishment",
              "stock_not_being_sold"]
DDL = {
    "oz_products": (
        "cabinet LowCardinality(String), product_id UInt64, offer_id String, name String, sku_fbo UInt64, "
        "sku_fbs UInt64, barcodes Array(String), is_archived UInt8, price Float64, old_price Float64, "
        "min_price Float64, created_at Nullable(DateTime('UTC')), json String",
        "MergeTree", "(cabinet, product_id)", "Ozon: товары, перезаливка каждый прогон"),
    "oz_stock_daily": (
        "snapshot_at DateTime('UTC'), cabinet LowCardinality(String), sku UInt64, offer_id String, name String, "
        "warehouse_id Int64, warehouse_name String, cluster_name String, turnover_grade String, ads Float64, idc Float64, "
        + ", ".join(f"{c} Float64" for c in STOCK_COLS),
        "MergeTree", "(snapshot_at, cabinet, sku, warehouse_id)", "Ozon: остатки sku × склад на snapshot_at"),
    "oz_postings": (
        f"cabinet LowCardinality(String), scheme LowCardinality(String), posting_number String, order_number String, "
        f"status String, substatus String, created_at {UTC}, in_process_at Nullable({UTC}), sku UInt64, offer_id String, "
        "name String, quantity Float64, price Float64, selling_price Float64, old_price Float64, payout Float64, "
        "commission_amount Float64, warehouse_name String, cluster_from String, cluster_to String, city String, "
        "delivery_type String, cancel_reason_id Int64, json String",
        "ReplacingMergeTree(_loaded_at)", "(cabinet, scheme, posting_number, sku)",
        "Ozon: отправления FBO/FBS × товар, последняя версия по _loaded_at"),
    "oz_accruals": (
        "cabinet LowCardinality(String), date Date, accrual_id UInt64, unit_number String, category String, "
        "delivery_schema String, sku UInt64, quantity Float64, type_id Int32, component String, amount Float64",
        "MergeTree", "(cabinet, date, accrual_id, sku, component)",
        "Ozon: начисления по дням, начисление × sku × вид; суммы со знаком (минус — удержание)"),
    "oz_accrual_types": (
        "id Int32, name String, description String", "MergeTree", "id", "Ozon: справочник видов начислений"),
    "oz_supply_orders": (
        f"cabinet LowCardinality(String), order_id UInt64, order_number String, state String, created_date {UTC}, "
        f"state_updated_date Nullable({UTC}), supply_id UInt64, bundle_id String, supply_state String, "
        "storage_warehouse String, dropoff_warehouse String, timeslot_from Nullable(DateTime('UTC')), json String",
        "ReplacingMergeTree(_loaded_at)", "(cabinet, order_id, supply_id)", "Ozon: заявки на поставку FBO"),
    "oz_supply_items": (
        "cabinet LowCardinality(String), bundle_id String, sku UInt64, product_id UInt64, offer_id String, "
        "barcode String, name String, quantity Float64",
        "MergeTree", "(cabinet, bundle_id, sku)", "Ozon: состав поставок, перезаписывается по bundle_id"),
}


def _ddl(table: str) -> str:
    cols, engine, key, comment = DDL[table]
    return (f"CREATE TABLE IF NOT EXISTS {DB}.{table} ({cols}, {LOADED}) ENGINE = {engine} ORDER BY {key} "
            f"COMMENT '{comment}. DAG rizottoaria__lire_ozon'")


def _json(x) -> str:
    import json

    return json.dumps(x, ensure_ascii=False)


def _dt(v):
    return v[:19].replace("T", " ") if v else None


def _f(v) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


class Ozon:
    def __init__(self, client_id: str, api_key: str):
        import requests

        self.s = requests.Session()
        self.s.headers.update({"Client-Id": client_id, "Api-Key": api_key})

    def post(self, path: str, body: dict) -> dict:
        import time

        for attempt in range(8):
            r = self.s.post(API + path, json=body, timeout=300)
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(min(60, 5 * (attempt + 1)))
                continue
            if r.status_code != 200:
                raise RuntimeError(f"Ozon {r.status_code} {path}: {r.text[:300]}")
            return r.json()
        raise RuntimeError(f"Ozon {path}: превышено число повторов")


def products(oz: Ozon, cab: str) -> list[dict]:
    ids, last = [], ""
    while True:
        r = oz.post("/v3/product/list", {"filter": {"visibility": "ALL"}, "last_id": last, "limit": 1000})["result"]
        ids += [x["product_id"] for x in r["items"]]
        last = r.get("last_id") or ""
        if len(r["items"]) < 1000 or not last:
            break
    out = []
    for i in range(0, len(ids), 1000):
        for p in oz.post("/v3/product/info/list", {"product_id": ids[i:i + 1000]}).get("items", []):
            src = {s.get("source"): s.get("sku") for s in p.get("sources") or []}
            out.append({"cabinet": cab, "product_id": p["id"], "offer_id": p.get("offer_id") or "",
                        "name": p.get("name") or "", "sku_fbo": src.get("sds") or p.get("sku") or 0,
                        "sku_fbs": src.get("fbs") or 0, "barcodes": [str(b) for b in p.get("barcodes") or []],
                        "is_archived": int(bool(p.get("is_archived") or p.get("is_autoarchived"))),
                        "price": _f(p.get("price")), "old_price": _f(p.get("old_price")),
                        "min_price": _f(p.get("min_price")), "created_at": _dt(p.get("created_at")),
                        "json": _json({k: v for k, v in p.items() if k not in ("images", "images360", "color_image")})})
    return out


def stock(oz: Ozon, cab: str, skus: list[int], snapshot_at: str) -> list[dict]:
    out = []
    for i in range(0, len(skus), 100):
        for x in oz.post("/v1/analytics/stocks", {"skus": [str(s) for s in skus[i:i + 100]]}).get("items", []):
            if not any(x.get(c) for c in STOCK_COLS):
                continue
            row = {"snapshot_at": snapshot_at, "cabinet": cab, "sku": x["sku"], "offer_id": x.get("offer_id") or "",
                   "name": x.get("name") or "", "warehouse_id": x.get("warehouse_id") or 0,
                   "warehouse_name": x.get("warehouse_name") or "", "cluster_name": x.get("cluster_name") or "",
                   "turnover_grade": x.get("turnover_grade") or "", "ads": _f(x.get("ads")), "idc": _f(x.get("idc"))}
            row.update({c: _f(x.get(c)) for c in STOCK_COLS})
            out.append(row)
    return out


def postings(oz: Ozon, cab: str, since: date, till: date) -> list[dict]:
    out = []
    for scheme, path in (("fbo", "/v3/posting/fbo/list"), ("fbs", "/v4/posting/fbs/list")):
        d = since
        while d < till:
            e = min(till, d + timedelta(days=30))
            cursor = ""
            while True:
                body = {"cursor": cursor, "limit": 100, "sort_dir": "ASC",
                        "filter": {"since": f"{d}T00:00:00Z", "to": f"{e}T00:00:00Z"},
                        "with": {"analytics_data": True, "financial_data": True}}
                r = oz.post(path, body)
                for p in r.get("postings") or []:
                    an = p.get("analytics_data") or {}
                    fin = p.get("financial_data") or {}
                    fprod = {x.get("product_id"): x for x in fin.get("products") or []}
                    for pr in p.get("products") or []:
                        f = fprod.get(pr.get("sku")) or {}
                        out.append({
                            "cabinet": cab, "scheme": scheme, "posting_number": p["posting_number"],
                            "order_number": p.get("order_number") or "", "status": p.get("status") or "",
                            "substatus": p.get("substatus") or "", "created_at": _dt(p.get("created_at")),
                            "in_process_at": _dt(p.get("in_process_at")), "sku": pr.get("sku") or 0,
                            "offer_id": pr.get("offer_id") or "", "name": pr.get("name") or "",
                            "quantity": _f(pr.get("quantity")), "price": _f((pr.get("price") or {}).get("amount")),
                            "selling_price": _f((pr.get("selling_price") or {}).get("amount")),
                            "old_price": _f(f.get("old_price")), "payout": _f(f.get("payout")),
                            "commission_amount": _f((f.get("commission") or {}).get("amount")),
                            "warehouse_name": an.get("warehouse_name") or "",
                            "cluster_from": fin.get("cluster_from") or "", "cluster_to": fin.get("cluster_to") or "",
                            "city": an.get("city") or "", "delivery_type": an.get("delivery_type") or "",
                            "cancel_reason_id": p.get("cancel_reason_id") or 0, "json": _json(p)})
                cursor = r.get("cursor") or ""
                if not r.get("has_next") or not cursor:
                    break
            d = e
    return out


COMMISSION_PARTS = ("sale_amount", "commission", "sale_commission", "bonus", "coinvestment")


def accruals(oz: Ozon, cab: str, day: date) -> list[dict]:
    out, last = [], ""
    while True:
        r = oz.post("/v1/finance/accrual/by-day", {"date": str(day), "last_id": last})
        for a in r.get("accruals") or []:
            base = {"cabinet": cab, "date": str(day), "accrual_id": a["accrual_id"],
                    "unit_number": a.get("unit_number") or "", "category": a.get("accrued_category") or ""}
            rows = []
            post = a.get("posting") or {}
            for pr in post.get("products") or []:
                b = dict(base, delivery_schema=post.get("delivery_schema") or "", sku=pr.get("sku") or 0,
                         quantity=_f(pr.get("quantity")))
                for s in (pr.get("delivery") or {}).get("services") or []:
                    rows.append(dict(b, type_id=s.get("type_id") or 0, component=str(s.get("type_id") or 0),
                                     amount=_f((s.get("accrued") or {}).get("amount"))))
                com = pr.get("commission") or {}
                for part in COMMISSION_PARTS:
                    if com.get(part) and _f(com[part].get("amount")):
                        rows.append(dict(b, type_id=0, component=part, amount=_f(com[part]["amount"])))
            for it in (a.get("item_fees") or {}).get("fees") or []:
                for s in it.get("fees") or []:
                    rows.append(dict(base, delivery_schema="", sku=it.get("sku") or 0, quantity=_f(it.get("quantity")),
                                     type_id=s.get("type_id") or 0, component=str(s.get("type_id") or 0),
                                     amount=_f((s.get("accrued") or {}).get("amount"))))
            for s in (a.get("container_fees") or {}).get("fees") or []:
                rows.append(dict(base, delivery_schema="", sku=0, quantity=0, type_id=s.get("type_id") or 0,
                                 component=str(s.get("type_id") or 0), amount=_f((s.get("accrued") or {}).get("amount"))))
            nf = a.get("non_item_fee")
            if nf:
                rows.append(dict(base, delivery_schema="", sku=0, quantity=0, type_id=nf.get("type_id") or 0,
                                 component=str(nf.get("type_id") or 0), amount=_f((nf.get("accrued") or {}).get("amount"))))
            if not rows:
                rows.append(dict(base, delivery_schema="", sku=0, quantity=0, type_id=-1, component="total",
                                 amount=_f((a.get("total_amount") or {}).get("amount"))))
            out += rows
        last = r.get("last_id") or ""
        if not last:
            return out


def supplies(oz: Ozon, cab: str, done_bundles: set) -> tuple[list[dict], list[dict], set]:
    ids, last = [], ""
    while True:
        body = {"filter": {"states": SUPPLY_STATES}, "limit": 100, "sort_by": 1, "sort_dir": "DESC"}
        if last:
            body["last_id"] = last
        r = oz.post("/v3/supply-order/list", body)
        ids += r.get("order_ids") or []
        last = r.get("last_id") or ""
        if len(r.get("order_ids") or []) < 100 or not last:
            break
    orders = []
    for i in range(0, len(ids), 50):
        orders += oz.post("/v3/supply-order/get", {"order_ids": [str(x) for x in ids[i:i + 50]]}).get("orders") or []
    rows, todo = [], []
    for o in orders:
        ts = ((o.get("timeslot") or {}).get("timeslot") or {}).get("from")
        for s in o.get("supplies") or [{}]:
            rows.append({"cabinet": cab, "order_id": o["order_id"], "order_number": o.get("order_number") or "",
                         "state": o.get("state") or "", "created_date": _dt(o.get("created_date")),
                         "state_updated_date": _dt(o.get("state_updated_date")), "supply_id": s.get("supply_id") or 0,
                         "bundle_id": s.get("bundle_id") or "", "supply_state": s.get("state") or "",
                         "storage_warehouse": (s.get("storage_warehouse") or {}).get("name") or "",
                         "dropoff_warehouse": (o.get("drop_off_warehouse") or {}).get("name") or "",
                         "timeslot_from": _dt(ts), "json": _json(o)})
            b = s.get("bundle_id")
            if b and not (b in done_bundles and o.get("state") in FINAL_STATES):
                todo.append(b)
    items, refreshed = [], set()
    for b in todo[:BUNDLES_PER_RUN]:
        last = ""
        while True:
            body = {"bundle_ids": [b], "limit": 100, "is_asc": True}
            if last:
                body["last_id"] = last
            r = oz.post("/v1/supply-order/bundle", body)
            items += [{"cabinet": cab, "bundle_id": b, "sku": x.get("sku") or 0, "product_id": x.get("product_id") or 0,
                       "offer_id": x.get("offer_id") or "", "barcode": str(x.get("barcode") or ""),
                       "name": x.get("name") or "", "quantity": _f(x.get("quantity"))} for x in r.get("items") or []]
            last = r.get("last_id") or ""
            if not r.get("has_next"):
                break
        refreshed.add(b)
    return rows, items, refreshed


class CH:
    def __init__(self, password: str):
        import requests

        self.s = requests.Session()
        self.s.auth = ("dbt", password)

    def q(self, query: str, data: bytes | None = None) -> str:
        if data is None:
            r = self.s.post(CH_URL, data=query.encode("utf-8"), timeout=600)
        else:
            r = self.s.post(CH_URL, params={"query": query}, data=data, timeout=600)
        if r.status_code != 200:
            raise RuntimeError(f"CH error {r.status_code}: {r.text[:500]}")
        return r.text

    def insert(self, table: str, rows: list[dict]) -> None:
        import json

        for i in range(0, len(rows), 20000):
            body = "\n".join(json.dumps(x, ensure_ascii=False) for x in rows[i:i + 20000]).encode("utf-8")
            self.q(f"INSERT INTO {DB}.{table} SETTINGS date_time_input_format='best_effort' FORMAT JSONEachRow", body)

    def ids_table(self, name: str, values) -> str:
        t = f"{DB}.{name}"
        self.q(f"DROP TABLE IF EXISTS {t}")
        self.q(f"CREATE TABLE {t} (v String) ENGINE = MergeTree ORDER BY v")
        self.insert(name, [{"v": str(v)} for v in values])
        return t


def run(cab: str, client_id: str, api_key: str, ch: CH, snapshot_at: str, today: date) -> None:
    oz = Ozon(client_id, api_key)
    cabinet = cab.lower()
    for t in DDL:
        ch.q(_ddl(t))

    types = oz.post("/v1/finance/accrual/types", {}).get("accrual_types") or []
    ch.q(f"TRUNCATE TABLE {DB}.oz_accrual_types")
    ch.insert("oz_accrual_types", [{"id": x["id"], "name": x.get("name") or "",
                                    "description": x.get("description") or ""} for x in types])

    prods = products(oz, cabinet)
    ch.q(f"DELETE FROM {DB}.oz_products WHERE cabinet = '{cabinet}'")
    ch.insert("oz_products", prods)
    print(f"{cabinet} oz_products: {len(prods)}")

    skus = sorted({p["sku_fbo"] for p in prods if p["sku_fbo"]})
    st = stock(oz, cabinet, skus, snapshot_at)
    ch.q(f"DELETE FROM {DB}.oz_stock_daily WHERE snapshot_at = '{snapshot_at}' AND cabinet = '{cabinet}'")
    ch.insert("oz_stock_daily", st)
    print(f"{cabinet} oz_stock_daily: {len(st)}")

    has = ch.q(f"SELECT count() FROM {DB}.oz_postings WHERE cabinet = '{cabinet}'").strip() != "0"
    since = today - timedelta(days=REFRESH_DAYS) if has else START_DATE
    posts = postings(oz, cabinet, since, today + timedelta(days=1))
    ch.insert("oz_postings", posts)
    ch.q(f"OPTIMIZE TABLE {DB}.oz_postings FINAL")
    print(f"{cabinet} oz_postings: {len(posts)} строк с {since}")

    last = ch.q(f"SELECT max(date) FROM {DB}.oz_accruals WHERE cabinet = '{cabinet}' HAVING count() > 0").strip()
    d = min(date.fromisoformat(last), today - timedelta(days=ACCRUAL_DAYS)) if last else START_DATE
    n = 0
    while d < today:
        rows = accruals(oz, cabinet, d)
        ch.q(f"DELETE FROM {DB}.oz_accruals WHERE cabinet = '{cabinet}' AND date = '{d}'")
        ch.insert("oz_accruals", rows)
        n += len(rows)
        d += timedelta(days=1)
    print(f"{cabinet} oz_accruals: {n} строк")

    done = set(ch.q(f"SELECT DISTINCT bundle_id FROM {DB}.oz_supply_items WHERE cabinet = '{cabinet}' "
                    "FORMAT TSV").split())
    heads, items, refreshed = supplies(oz, cabinet, done)
    ch.insert("oz_supply_orders", heads)
    ch.q(f"OPTIMIZE TABLE {DB}.oz_supply_orders FINAL")
    if refreshed:
        t = ch.ids_table("oz_supply_items__ids", refreshed)
        ch.q(f"DELETE FROM {DB}.oz_supply_items WHERE cabinet = '{cabinet}' AND bundle_id IN (SELECT v FROM {t})")
        ch.q(f"DROP TABLE {t}")
    ch.insert("oz_supply_items", items)
    print(f"{cabinet} oz_supply_orders: {len(heads)}, состав перечитан у {len(refreshed)} ({len(items)} строк)")


@dag(
    dag_id="rizottoaria__lire_ozon",
    schedule="0 0 * * *",
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "ozon", "clickhouse"],
    default_args={"retries": 3, "retry_delay": timedelta(minutes=20), "on_failure_callback": on_task_failure},
    doc_md=__doc__,
)
def lire_ozon():

    @task(execution_timeout=timedelta(hours=4))
    def load_ozon(logical_date=None, dag_run=None) -> None:
        from datetime import timezone

        from airflow.sdk import Variable

        snap = (logical_date or dag_run.run_after).astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        ch = CH(Variable.get("CH_DBT_PASSWORD"))
        found = 0
        for cab in CABINETS:
            cid = Variable.get(f"OZON_CLIENT_ID_{cab}", default=None)
            key = Variable.get(f"OZON_API_KEY_{cab}", default=None)
            if cid and key:
                found += 1
                run(cab, cid, key, ch, snap.strftime("%Y-%m-%d %H:%M:%S"), snap.date())
        if not found:
            raise RuntimeError("Нет ни одной пары OZON_CLIENT_ID_/OZON_API_KEY_ в Variables")

    load_ozon()


lire_ozon()
