"""
rizottoaria__lire_ym

Яндекс Маркет Partner API (кабинеты Анютина и Лире) в ClickHouse на 185, база lire. Раз в день в 00:00 UTC.
Кабинет подключается, когда в Airflow есть Variable YM_API_KEY_<КАБИНЕТ> (кладёт set_marketplace_keys.ps1).
Все кампании (магазины) ключа берутся из /v2/campaigns.

- lire.ym_offers      — товары кабинета: offer_id (ваш SKU), market_sku, название, баркоды. Перезаливка.
- lire.ym_stock_daily — остатки offer_id × склад Маркета × тип остатка (FIT, AVAILABLE, DEFECT, ...)
                        на snapshot_at.
- lire.ym_orders      — заказы (/stats/orders), строка = заказ × товар: цена покупателя, выплата Маркета,
                        комиссии и платежи заказа (в orders_json). Каждый прогон перечитываются заказы
                        последних REFRESH_DAYS дней, версия по _loaded_at.

Креды: YM_API_KEY_*, CH_DBT_PASSWORD.
"""
from datetime import date, datetime, timedelta

from airflow.sdk import dag, task
from lire_alerts import on_task_failure

CH_URL = "http://clickhouse:8123/"
DB = "lire"
CABINETS = ("ANUTINA", "LIRE")
API = "https://api.partner.market.yandex.ru"
START_DATE = date(2026, 1, 1)
REFRESH_DAYS = 60

LOADED = "_loaded_at DateTime64(3, 'UTC') DEFAULT now64(3)"
DDL = {
    "ym_offers": (
        "cabinet LowCardinality(String), business_id UInt64, offer_id String, market_sku UInt64, name String, "
        "category String, vendor String, barcodes Array(String), json String",
        "MergeTree", "(cabinet, offer_id)", "Маркет: товары кабинета, перезаливка"),
    "ym_stock_daily": (
        "snapshot_at DateTime('UTC'), cabinet LowCardinality(String), campaign_id UInt64, warehouse_id UInt64, "
        "offer_id String, stock_type LowCardinality(String), count Float64, updated_at Nullable(DateTime('UTC'))",
        "MergeTree", "(snapshot_at, cabinet, offer_id, warehouse_id, stock_type)",
        "Маркет: остатки offer_id × склад × тип на snapshot_at"),
    "ym_orders": (
        "cabinet LowCardinality(String), campaign_id UInt64, order_id UInt64, creation_date Date, "
        "status_update_date Nullable(DateTime('UTC')), status String, payment_type String, region String, "
        "line UInt16, offer_id String, market_sku UInt64, offer_name String, count Float64, "
        "warehouse_id UInt64, warehouse_name String, buyer_price Float64, buyer_total Float64, "
        "marketplace_price Float64, marketplace_total Float64, order_commissions Float64, "
        "order_payments Float64, order_json String",
        "ReplacingMergeTree(_loaded_at)", "(cabinet, campaign_id, order_id, line)",
        "Маркет: заказы × товар; order_commissions/order_payments — суммы по заказу целиком, на первой строке"),
}


def _ddl(table: str) -> str:
    cols, engine, key, comment = DDL[table]
    return (f"CREATE TABLE IF NOT EXISTS {DB}.{table} ({cols}, {LOADED}) ENGINE = {engine} ORDER BY {key} "
            f"COMMENT '{comment}. DAG rizottoaria__lire_ym'")


def _json(x) -> str:
    import json

    return json.dumps(x, ensure_ascii=False)


def _ts(v):
    """'2026-12-30T03:24:11.528+03:00' → UTC 'YYYY-MM-DD HH:MM:SS'."""
    if not v:
        return None
    from datetime import timezone

    return datetime.fromisoformat(v).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class YM:
    def __init__(self, key: str):
        import requests

        self.s = requests.Session()
        self.s.headers["Api-Key"] = key

    def call(self, method: str, path: str, body=None, params=None) -> dict:
        import time

        for attempt in range(8):
            r = self.s.request(method, API + path, json=body, params=params, timeout=300)
            if r.status_code == 420 or r.status_code == 429 or r.status_code >= 500:
                time.sleep(min(60, 10 * (attempt + 1)))
                continue
            if r.status_code != 200:
                raise RuntimeError(f"YM {r.status_code} {path}: {r.text[:300]}")
            return r.json()
        raise RuntimeError(f"YM {path}: превышено число повторов")

    def pages(self, method: str, path: str, body: dict, limit: int, getter):
        token = None
        while True:
            params = {"limit": limit}
            if token:
                params["page_token"] = token
            res = self.call(method, path, body, params).get("result") or {}
            yield from getter(res)
            token = (res.get("paging") or {}).get("nextPageToken")
            if not token:
                return


def offers(ym: YM, cab: str, business_id: int) -> list[dict]:
    out = []
    for m in ym.pages("POST", f"/v2/businesses/{business_id}/offer-mappings", {}, 200,
                      lambda r: r.get("offerMappings") or []):
        o, mp = m.get("offer") or {}, m.get("mapping") or {}
        out.append({"cabinet": cab, "business_id": business_id, "offer_id": o.get("offerId") or "",
                    "market_sku": mp.get("marketSku") or 0, "name": o.get("name") or "",
                    "category": o.get("category") or "", "vendor": o.get("vendor") or "",
                    "barcodes": [str(b) for b in o.get("barcodes") or []],
                    "json": _json({k: v for k, v in o.items() if k not in ("pictures", "videos", "description")})})
    return out


def stock(ym: YM, cab: str, campaign_id: int, snapshot_at: str) -> list[dict]:
    out = []
    for w in ym.pages("POST", f"/v2/campaigns/{campaign_id}/offers/stocks", {}, 200,
                      lambda r: r.get("warehouses") or []):
        for o in w.get("offers") or []:
            for s in o.get("stocks") or []:
                if s.get("count"):
                    out.append({"snapshot_at": snapshot_at, "cabinet": cab, "campaign_id": campaign_id,
                                "warehouse_id": w.get("warehouseId") or 0, "offer_id": o.get("offerId") or "",
                                "stock_type": s.get("type") or "", "count": s["count"],
                                "updated_at": _ts(o.get("updatedAt"))})
    return out


def orders(ym: YM, cab: str, campaign_id: int, since: date, till: date) -> list[dict]:
    out = []
    d = since
    while d <= till:
        e = min(till, d + timedelta(days=30))
        body = {"dateFrom": str(d), "dateTo": str(e)}
        for o in ym.pages("POST", f"/v2/campaigns/{campaign_id}/stats/orders", body, 200,
                          lambda r: r.get("orders") or []):
            com = sum(float(c.get("actual") or c.get("predicted") or 0) for c in o.get("commissions") or [])
            pay = sum(float(p.get("total") or 0) for p in o.get("payments") or [])
            for i, it in enumerate(o.get("items") or []):
                pr = {p.get("type"): p for p in it.get("prices") or []}
                wh = it.get("warehouse") or {}
                out.append({
                    "cabinet": cab, "campaign_id": campaign_id, "order_id": o["id"],
                    "creation_date": o.get("creationDate"), "status_update_date": _ts(o.get("statusUpdateDate")),
                    "status": o.get("status") or "", "payment_type": o.get("paymentType") or "",
                    "region": (o.get("deliveryRegion") or {}).get("name") or "", "line": i,
                    "offer_id": it.get("shopSku") or "", "market_sku": it.get("marketSku") or 0,
                    "offer_name": it.get("offerName") or "", "count": it.get("count") or 0,
                    "warehouse_id": wh.get("id") or 0, "warehouse_name": wh.get("name") or "",
                    "buyer_price": (pr.get("BUYER") or {}).get("costPerItem") or 0,
                    "buyer_total": (pr.get("BUYER") or {}).get("total") or 0,
                    "marketplace_price": (pr.get("MARKETPLACE") or {}).get("costPerItem") or 0,
                    "marketplace_total": (pr.get("MARKETPLACE") or {}).get("total") or 0,
                    "order_commissions": com if i == 0 else 0, "order_payments": pay if i == 0 else 0,
                    "order_json": _json(o) if i == 0 else ""})
        d = e + timedelta(days=1)
    return out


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


def run(cab: str, key: str, ch: CH, snapshot_at: str, today: date) -> None:
    ym = YM(key)
    cabinet = cab.lower()
    for t in DDL:
        ch.q(_ddl(t))
    campaigns = ym.call("GET", "/v2/campaigns").get("campaigns") or []
    businesses = sorted({c["business"]["id"] for c in campaigns})

    offs = [o for b in businesses for o in offers(ym, cabinet, b)]
    ch.q(f"DELETE FROM {DB}.ym_offers WHERE cabinet = '{cabinet}'")
    ch.insert("ym_offers", offs)
    print(f"{cabinet} ym_offers: {len(offs)}")

    st = [s for c in campaigns for s in stock(ym, cabinet, c["id"], snapshot_at)]
    ch.q(f"DELETE FROM {DB}.ym_stock_daily WHERE snapshot_at = '{snapshot_at}' AND cabinet = '{cabinet}'")
    ch.insert("ym_stock_daily", st)
    print(f"{cabinet} ym_stock_daily: {len(st)}")

    has = ch.q(f"SELECT count() FROM {DB}.ym_orders WHERE cabinet = '{cabinet}'").strip() != "0"
    since = today - timedelta(days=REFRESH_DAYS) if has else START_DATE
    ords = [o for c in campaigns for o in orders(ym, cabinet, c["id"], since, today)]
    ch.insert("ym_orders", ords)
    ch.q(f"OPTIMIZE TABLE {DB}.ym_orders FINAL")
    print(f"{cabinet} ym_orders: {len(ords)} строк с {since}")


@dag(
    dag_id="rizottoaria__lire_ym",
    schedule="0 0 * * *",
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "yandex_market", "clickhouse"],
    default_args={"retries": 3, "retry_delay": timedelta(minutes=20), "on_failure_callback": on_task_failure},
    doc_md=__doc__,
)
def lire_ym():

    @task(execution_timeout=timedelta(hours=2))
    def load_ym(logical_date=None, dag_run=None) -> None:
        from datetime import timezone

        from airflow.sdk import Variable

        snap = (logical_date or dag_run.run_after).astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        ch = CH(Variable.get("CH_DBT_PASSWORD"))
        found = 0
        for cab in CABINETS:
            key = Variable.get(f"YM_API_KEY_{cab}", default=None)
            if key:
                found += 1
                run(cab, key, ch, snap.strftime("%Y-%m-%d %H:%M:%S"), snap.date())
        if not found:
            raise RuntimeError("Нет ни одного YM_API_KEY_<КАБИНЕТ> в Variables")

    load_ym()


lire_ym()
