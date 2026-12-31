"""
rizottoaria__lire_wb

Wildberries (кабинеты Анютина и Лире) в ClickHouse на 185, база lire. Раз в день в 00:00 UTC.
Кабинет подключается, когда в Airflow есть Variable WB_TOKEN_<КАБИНЕТ> (кладёт set_marketplace_keys.ps1).

- lire.wb_sales     — продажи и возвраты (statistics-api /api/v1/supplier/sales). Ключ cabinet + sale_id,
                      последняя версия по last_change_date. Возвраты: sale_id начинается с R, суммы < 0.
- lire.wb_orders    — заказы (/api/v1/supplier/orders). Ключ cabinet + srid, с признаком отмены.
- lire.wb_stock_daily — остатки на складах WB на snapshot_at (UTC): баркод × склад. Строки
                      «В пути до получателей», «В пути возвраты на склад WB» — отдельным warehouse_kind.
                      Источник — асинхронный отчёт /api/v1/warehouse_remains (новый метод
                      stocks-report/wb-warehouses требует персональный или сервисный токен).
- lire.wb_supplies, lire.wb_supply_goods — поставки FBW и товары в них (supplies-api).
- lire.wb_realization — еженедельный отчёт о реализации (finance-api sales-reports/detailed, нужна категория
                      токена «Финансы»): строка = операция (продажа, возврат, логистика, хранение, штраф, удержание).
                      Ключ rrd_id. Каждый прогон перечитываются отчёты за последние REALIZATION_DAYS дней.

Продажи и заказы грузятся инкрементально от последнего last_change_date минус сутки; первый
прогон — с START_DATE. Даты WB — московское время, хранятся как есть в DateTime('Europe/Moscow').
Креды: WB_TOKEN_ANUTINA / WB_TOKEN_LIRE, CH_DBT_PASSWORD.
"""
from datetime import date, datetime, timedelta

from airflow.sdk import dag, task
from lire_alerts import on_task_failure

CH_URL = "http://clickhouse:8123/"
DB = "lire"
CABINETS = ("ANUTINA", "LIRE")
START_DATE = "2026-01-01"
STAT = "https://statistics-api.wildberries.ru/api/v1/supplier"
REMAINS = "https://seller-analytics-api.wildberries.ru/api/v1/warehouse_remains"
SUPPLIES = "https://supplies-api.wildberries.ru/api/v1/supplies"
FINANCE = "https://finance-api.wildberries.ru/api/finance/v1/sales-reports/detailed"
REALIZATION_DAYS = 28
REAL_NUM = ["retailPrice", "retailAmount", "retailPriceWithDisc", "ppvzSalesCommission", "ppvzReward", "forPay",
            "acquiringFee", "deliveryService", "penalty", "additionalPayment", "rebillLogisticCost", "paidStorage",
            "deduction", "paidAcceptance", "cashbackAmount", "installmentCofinancingAmount"]

LOADED = "_loaded_at DateTime64(3, 'UTC') DEFAULT now64(3)"
MSK = "DateTime('Europe/Moscow')"
DDL = {
    "wb_sales": (
        f"cabinet LowCardinality(String), sale_id String, srid String, date {MSK}, last_change_date {MSK}, "
        "nm_id UInt64, barcode String, supplier_article String, tech_size String, brand String, subject String, "
        "category String, warehouse_name String, warehouse_type String, region_name String, "
        "is_return UInt8, total_price Float64, discount_percent Float64, spp Float64, price_with_disc Float64, "
        "finished_price Float64, for_pay Float64, payment_sale_amount Float64, income_id UInt64, json String",
        "ReplacingMergeTree(last_change_date)", "(cabinet, sale_id)",
        "WB: продажи (S…) и возвраты (R…), последняя версия по last_change_date"),
    "wb_orders": (
        f"cabinet LowCardinality(String), srid String, date {MSK}, last_change_date {MSK}, nm_id UInt64, "
        "barcode String, supplier_article String, tech_size String, brand String, subject String, category String, "
        "warehouse_name String, warehouse_type String, region_name String, is_cancel UInt8, "
        f"cancel_date Nullable({MSK}), total_price Float64, discount_percent Float64, spp Float64, "
        "price_with_disc Float64, finished_price Float64, income_id UInt64, json String",
        "ReplacingMergeTree(last_change_date)", "(cabinet, srid)", "WB: заказы, последняя версия по last_change_date"),
    "wb_stock_daily": (
        "snapshot_at DateTime('UTC'), cabinet LowCardinality(String), barcode String, nm_id UInt64, "
        "vendor_code String, tech_size String, brand String, subject String, volume Float64, "
        "warehouse_name String, warehouse_kind LowCardinality(String), quantity Float64",
        "MergeTree", "(snapshot_at, cabinet, barcode, warehouse_name)",
        "WB: остатки баркод × склад на snapshot_at; warehouse_kind = warehouse / to_client / from_client / total"),
    "wb_supplies": (
        f"cabinet LowCardinality(String), supply_id UInt64, preorder_id UInt64, create_date {MSK}, "
        f"supply_date Nullable({MSK}), fact_date Nullable({MSK}), updated_date Nullable({MSK}), status_id UInt8, "
        "box_type_id UInt8, json String",
        "ReplacingMergeTree(_loaded_at)", "(cabinet, supply_id, preorder_id)", "WB: поставки FBW"),
    "wb_supply_goods": (
        "cabinet LowCardinality(String), supply_id UInt64, preorder_id UInt64, barcode String, nm_id UInt64, "
        "vendor_code String, tech_size String, quantity Float64, accepted_quantity Nullable(Float64), json String",
        "MergeTree", "(cabinet, supply_id, preorder_id, barcode)", "WB: товары в поставках FBW, перезаписываются по поставке"),
}
DDL["wb_realization"] = (
    "cabinet LowCardinality(String), report_id UInt64, rrd_id UInt64, date_from Date, date_to Date, "
    f"create_date Nullable(Date), rr_date Nullable(Date), order_dt Nullable({MSK}), sale_dt Nullable({MSK}), "
    "nm_id UInt64, barcode String, vendor_code String, tech_size String, subject String, doc_type_name String, "
    "seller_oper_name String, bonus_type_name String, quantity Float64, delivery_amount Float64, "
    "return_amount Float64, office_name String, delivery_method String, srid String, "
    + ", ".join(f"{''.join('_' + ch.lower() if ch.isupper() else ch for ch in c)} Float64" for c in REAL_NUM)
    + ", json String",
    "ReplacingMergeTree(_loaded_at)", "(cabinet, rrd_id)",
    "WB: отчёт о реализации по строкам; суммы в рублях, знак как у WB (doc_type_name Возврат — возврат)")
STATUS_DONE = (5, 6)  # 5 — принято, 6 — отгружено на воротах: такие поставки больше не меняются
# У /supplies/{id}/goods жёсткий лимит (WB просит ждать до 15 минут), поэтому товары перечитываются
# только у поставок моложе GOODS_DAYS и не больше GOODS_PER_RUN поставок за прогон; остальное — в следующие дни.
GOODS_DAYS = 60
GOODS_PER_RUN = 15


def _ddl(table: str) -> str:
    cols, engine, key, comment = DDL[table]
    return (f"CREATE TABLE IF NOT EXISTS {DB}.{table} ({cols}, {LOADED}) ENGINE = {engine} ORDER BY {key} "
            f"COMMENT '{comment}. DAG rizottoaria__lire_wb'")


class RateLimited(Exception):
    pass


class WB:
    def __init__(self, token: str):
        import requests

        self.s = requests.Session()
        self.s.headers["Authorization"] = token

    def call(self, method: str, url: str, max_wait: float = 900, **kw):
        import time

        for _ in range(10):
            r = self.s.request(method, url, timeout=300, **kw)
            if r.status_code == 429:
                wait = float(r.headers.get("X-Ratelimit-Retry", 60))
                if wait > max_wait:
                    raise RateLimited(f"{url}: WB просит ждать {wait:.0f} с")
                time.sleep(wait + 1)
                continue
            if r.status_code >= 500:
                time.sleep(30)
                continue
            if r.status_code == 204:
                return None
            if r.status_code != 200:
                raise RuntimeError(f"WB {r.status_code} {url}: {r.text[:300]}")
            return r.json()
        raise RuntimeError(f"WB {url}: превышено число повторов")


def _json(x: dict) -> str:
    import json

    return json.dumps(x, ensure_ascii=False)


def _dt(v):
    return v[:19].replace("T", " ") if v and not v.startswith("0001") else None


def stat_rows(wb: WB, kind: str, since: str) -> list[dict]:
    """sales/orders с lastChangeDate >= since. Страница до 80 тыс. строк, следующая — от последнего lastChangeDate."""
    import time

    out, seen = [], set()
    while True:
        page = wb.call("GET", f"{STAT}/{kind}", params={"dateFrom": since}) or []
        fresh = [x for x in page if (x.get("saleID") or x.get("srid"), x["lastChangeDate"]) not in seen]
        for x in fresh:
            seen.add((x.get("saleID") or x.get("srid"), x["lastChangeDate"]))
        out += fresh
        if len(page) < 80000 or not fresh:
            return out
        since = page[-1]["lastChangeDate"]
        time.sleep(61)  # лимит statistics-api: 1 запрос в минуту


def sale_row(cab: str, x: dict) -> dict:
    return {
        "cabinet": cab, "sale_id": x.get("saleID", ""), "srid": x.get("srid", ""), "date": _dt(x["date"]),
        "last_change_date": _dt(x["lastChangeDate"]), "nm_id": x.get("nmId") or 0, "barcode": str(x.get("barcode", "")),
        "supplier_article": x.get("supplierArticle", ""), "tech_size": str(x.get("techSize", "")),
        "brand": x.get("brand", ""), "subject": x.get("subject", ""), "category": x.get("category", ""),
        "warehouse_name": x.get("warehouseName", ""), "warehouse_type": x.get("warehouseType", ""),
        "region_name": x.get("regionName", ""), "is_return": int(str(x.get("saleID", "")).startswith("R")),
        "total_price": x.get("totalPrice") or 0, "discount_percent": x.get("discountPercent") or 0,
        "spp": x.get("spp") or 0, "price_with_disc": x.get("priceWithDisc") or 0,
        "finished_price": x.get("finishedPrice") or 0, "for_pay": x.get("forPay") or 0,
        "payment_sale_amount": x.get("paymentSaleAmount") or 0, "income_id": x.get("incomeID") or 0, "json": _json(x)}


def order_row(cab: str, x: dict) -> dict:
    return {
        "cabinet": cab, "srid": x.get("srid", ""), "date": _dt(x["date"]), "last_change_date": _dt(x["lastChangeDate"]),
        "nm_id": x.get("nmId") or 0, "barcode": str(x.get("barcode", "")), "supplier_article": x.get("supplierArticle", ""),
        "tech_size": str(x.get("techSize", "")), "brand": x.get("brand", ""), "subject": x.get("subject", ""),
        "category": x.get("category", ""), "warehouse_name": x.get("warehouseName", ""),
        "warehouse_type": x.get("warehouseType", ""), "region_name": x.get("regionName", ""),
        "is_cancel": int(bool(x.get("isCancel"))), "cancel_date": _dt(x.get("cancelDate")),
        "total_price": x.get("totalPrice") or 0, "discount_percent": x.get("discountPercent") or 0,
        "spp": x.get("spp") or 0, "price_with_disc": x.get("priceWithDisc") or 0,
        "finished_price": x.get("finishedPrice") or 0, "income_id": x.get("incomeID") or 0, "json": _json(x)}


PSEUDO = {"В пути до получателей": "to_client", "В пути возвраты на склад WB": "from_client",
          "Всего находится на складах": "total"}


def remains_rows(wb: WB, cab: str, snapshot_at: str) -> list[dict]:
    import time

    flags = {k: "true" for k in ("groupByBrand", "groupBySubject", "groupBySa", "groupByNm",
                                 "groupByBarcode", "groupBySize")}
    tid = wb.call("GET", REMAINS, params=flags)["data"]["taskId"]
    for _ in range(100):
        time.sleep(6)
        st = (wb.call("GET", f"{REMAINS}/tasks/{tid}/status") or {}).get("data", {}).get("status")
        if st == "done":
            break
        if st in ("error", "canceled", "purged"):
            raise RuntimeError(f"WB warehouse_remains: отчёт {st}")
    else:
        raise RuntimeError("WB warehouse_remains: отчёт не готов за 10 минут")
    out = []
    for x in wb.call("GET", f"{REMAINS}/tasks/{tid}/download") or []:
        base = {"snapshot_at": snapshot_at, "cabinet": cab, "barcode": str(x.get("barcode") or ""),
                "nm_id": x.get("nmId") or 0, "vendor_code": x.get("vendorCode") or "",
                "tech_size": str(x.get("techSize") or ""), "brand": x.get("brand") or "",
                "subject": x.get("subjectName") or "", "volume": x.get("volume") or 0}
        for w in x.get("warehouses") or []:
            name = w.get("warehouseName") or ""
            if w.get("quantity"):
                out.append(dict(base, warehouse_name=name, warehouse_kind=PSEUDO.get(name, "warehouse"),
                                quantity=w["quantity"]))
    return out


def supplies(wb: WB, cab: str, known_done: set) -> tuple[list[dict], list[dict], set]:
    """Список поставок и товары незакрытых свежих поставок (не больше GOODS_PER_RUN за прогон)."""
    heads, offset = [], 0
    while True:
        page = wb.call("POST", SUPPLIES, params={"limit": 1000, "offset": offset}, json={}) or []
        heads += page
        if len(page) < 1000:
            break
        offset += 1000
    rows = [{"cabinet": cab, "supply_id": s.get("supplyID") or 0, "preorder_id": s.get("preorderID") or 0,
             "create_date": _dt(s.get("createDate")), "supply_date": _dt(s.get("supplyDate")),
             "fact_date": _dt(s.get("factDate")), "updated_date": _dt(s.get("updatedDate")),
             "status_id": s.get("statusID") or 0, "box_type_id": s.get("boxTypeID") or 0, "json": _json(s)}
            for s in heads]

    cutoff = (datetime.now() - timedelta(days=GOODS_DAYS)).strftime("%Y-%m-%d")
    todo = [r for r in rows if (r["supply_id"], r["preorder_id"]) not in known_done
            and (r["create_date"] or "") >= cutoff]
    todo.sort(key=lambda r: (r["status_id"] in STATUS_DONE, -(r["supply_id"] or r["preorder_id"])))
    goods, refreshed = [], set()
    for r in todo[:GOODS_PER_RUN]:
        sid, pid = r["supply_id"], r["preorder_id"]
        params = {"limit": 1000, "offset": 0}
        if not sid:
            params["isPreorderID"] = "true"
        got = []
        try:
            while True:
                page = wb.call("GET", f"{SUPPLIES}/{sid or pid}/goods", max_wait=120, params=params) or []
                got += page
                if len(page) < 1000:
                    break
                params["offset"] += 1000
        except RateLimited as e:
            print(f"товары поставок: {e}; остальные {len(todo) - len(refreshed)} — в следующие прогоны")
            break
        goods += [{"cabinet": cab, "supply_id": sid, "preorder_id": pid, "barcode": str(g.get("barcode") or ""),
                   "nm_id": g.get("nmID") or 0, "vendor_code": g.get("vendorCode") or "",
                   "tech_size": str(g.get("techSize") or ""), "quantity": g.get("quantity") or 0,
                   "accepted_quantity": g.get("acceptedQuantity"), "json": _json(g)} for g in got]
        refreshed.add((sid, pid))
    return rows, goods, refreshed


def _snake(c: str) -> str:
    return "".join("_" + ch.lower() if ch.isupper() else ch for ch in c)


def _d10(v):
    return v[:10] if v else None


def realization(wb: WB, cab: str, since: str, till: str) -> list[dict]:
    """Еженедельные отчёты, пересекающиеся с [since, till]. Пагинация по rrdId до ответа 204, лимит 1 запрос/мин."""
    import time

    out, rrd = [], 0
    while True:
        page = wb.call("POST", FINANCE, json={"dateFrom": since, "dateTo": till, "limit": 100000, "rrdId": rrd,
                                              "period": "weekly"}) or []
        for x in page:
            row = {"cabinet": cab, "report_id": x.get("reportId") or 0, "rrd_id": x["rrdId"],
                   "date_from": x.get("dateFrom"), "date_to": x.get("dateTo"), "create_date": _d10(x.get("createDate")),
                   "rr_date": _d10(x.get("rrDate")), "order_dt": x.get("orderDt") or None, "sale_dt": x.get("saleDt") or None,
                   "nm_id": x.get("nmId") or 0, "barcode": str(x.get("sku") or ""), "vendor_code": x.get("vendorCode") or "",
                   "tech_size": str(x.get("techSize") or ""), "subject": x.get("subjectName") or "",
                   "doc_type_name": x.get("docTypeName") or "", "seller_oper_name": x.get("sellerOperName") or "",
                   "bonus_type_name": x.get("bonusTypeName") or "", "quantity": x.get("quantity") or 0,
                   "delivery_amount": x.get("deliveryAmount") or 0, "return_amount": x.get("returnAmount") or 0,
                   "office_name": x.get("officeName") or "", "delivery_method": x.get("deliveryMethod") or "",
                   "srid": x.get("srid") or "", "json": _json(x)}
            for c in REAL_NUM:
                try:
                    row[_snake(c)] = float(x.get(c) or 0)
                except (TypeError, ValueError):
                    row[_snake(c)] = 0.0
            out.append(row)
        if not page:
            return out
        rrd = page[-1]["rrdId"]
        time.sleep(61)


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
            self.q(f"INSERT INTO {DB}.{table} SETTINGS date_time_input_format='best_effort' FORMAT JSONEachRow",
                   body)


def run(cab: str, token: str, ch: CH, snapshot_at: str) -> None:
    wb = WB(token)
    cabinet = cab.lower()
    for t in DDL:
        ch.q(_ddl(t))

    failed = []

    try:
        for kind, table, conv in (("sales", "wb_sales", sale_row), ("orders", "wb_orders", order_row)):
            last = ch.q(f"SELECT toString(max(last_change_date) - INTERVAL 1 DAY) FROM {DB}.{table} "
                        f"WHERE cabinet = '{cabinet}' HAVING count() > 0").strip()
            since = last.replace(" ", "T") if last else START_DATE
            rows = [conv(cabinet, x) for x in stat_rows(wb, kind, since)]
            ch.insert(table, rows)
            ch.q(f"OPTIMIZE TABLE {DB}.{table} FINAL")
            print(f"{cabinet} {table}: {len(rows)} строк с {since}")
    except RateLimited as e:
        failed.append("продажи/заказы")
        print(f"{cabinet} продажи/заказы: пропущено, {e}")

    try:
        last = ch.q(f"SELECT max(date_to) FROM {DB}.wb_realization WHERE cabinet = '{cabinet}' HAVING count() > 0").strip()
        today = snapshot_at[:10]
        since = str(min(date.fromisoformat(last), date.fromisoformat(today)) - timedelta(days=REALIZATION_DAYS)) \
            if last else START_DATE
        real = realization(wb, cabinet, since, today)
        ch.insert("wb_realization", real)
        ch.q(f"OPTIMIZE TABLE {DB}.wb_realization FINAL")
        print(f"{cabinet} wb_realization: {len(real)} строк с {since}")
    except RateLimited as e:
        failed.append("реализация")
        print(f"{cabinet} реализация: пропущено, {e}")

    try:
        stock = remains_rows(wb, cabinet, snapshot_at)
        ch.q(f"DELETE FROM {DB}.wb_stock_daily WHERE snapshot_at = '{snapshot_at}' AND cabinet = '{cabinet}'")
        ch.insert("wb_stock_daily", stock)
        print(f"{cabinet} wb_stock_daily: {len(stock)} строк")
    except RateLimited as e:
        failed.append("остатки")
        print(f"{cabinet} остатки: пропущено, {e}")

    try:
        done = set()
        for line in ch.q(f"SELECT DISTINCT s.supply_id, s.preorder_id FROM {DB}.wb_supplies s FINAL "
                         f"JOIN (SELECT DISTINCT supply_id, preorder_id FROM {DB}.wb_supply_goods "
                         f"WHERE cabinet = '{cabinet}') g USING (supply_id, preorder_id) "
                         f"WHERE s.cabinet = '{cabinet}' AND s.status_id IN {STATUS_DONE} FORMAT TSV").splitlines():
            a, b = line.split("\t")
            done.add((int(a), int(b)))
        heads, goods, refreshed = supplies(wb, cabinet, done)
        ch.insert("wb_supplies", heads)
        ch.q(f"OPTIMIZE TABLE {DB}.wb_supplies FINAL")
        if refreshed:
            cond = " OR ".join(f"(supply_id = {a} AND preorder_id = {b})" for a, b in refreshed)
            ch.q(f"DELETE FROM {DB}.wb_supply_goods WHERE cabinet = '{cabinet}' AND ({cond})")
        ch.insert("wb_supply_goods", goods)
        print(f"{cabinet} wb_supplies: {len(heads)}, товары перечитаны у {len(refreshed)} поставок ({len(goods)} строк)")
    except RateLimited as e:
        failed.append("поставки")
        print(f"{cabinet} поставки: пропущено, {e}")

    if failed:
        raise RateLimited(f"{cabinet}: не загружено из-за лимитов WB: {', '.join(failed)}")

@dag(
    dag_id="rizottoaria__lire_wb",
    schedule="0 0 * * *",
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "wb", "clickhouse"],
    default_args={"retries": 3, "retry_delay": timedelta(minutes=20), "on_failure_callback": on_task_failure},
    doc_md=__doc__,
)
def lire_wb():

    @task(execution_timeout=timedelta(hours=2))
    def load_wb(logical_date=None, dag_run=None) -> None:
        from datetime import timezone

        from airflow.sdk import Variable

        snap = (logical_date or dag_run.run_after).astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        ch = CH(Variable.get("CH_DBT_PASSWORD"))
        found = 0
        for cab in CABINETS:
            token = Variable.get(f"WB_TOKEN_{cab}", default=None)
            if token:
                found += 1
                run(cab, token, ch, snap.strftime("%Y-%m-%d %H:%M:%S"))
        if not found:
            raise RuntimeError("Нет ни одного WB_TOKEN_<КАБИНЕТ> в Variables")

    load_wb()


lire_wb()
