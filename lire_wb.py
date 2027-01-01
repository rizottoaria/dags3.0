"""
rizottoaria__lire_wb

Wildberries (кабинеты Анютина и Лире) в ClickHouse на 185, база lire. Запуск каждый час (HH:05 UTC).
Кабинет подключается, когда в Airflow есть Variable WB_TOKEN_<КАБИНЕТ> (кладёт set_marketplace_keys.ps1).

Лимиты WB зависят от типа токена. У базового: продажи 1 запрос в 2 ч, заказы 1 в 3 ч, отчёт о реализации
2 в сутки (интервал 12 ч), остатки 4 в час; у персонального почти всё 1 запрос в минуту. Поэтому загрузка
разбита на блоки (продажи, заказы, реализация, остатки, поставки) и каждый ведёт своё состояние в
lire.wb_api_state: до какого времени WB его заблокировал (next_allowed_at), с какого места продолжать
(cursor) и за какой день он уже загружен (done_day). Ежечасный прогон берёт только то, что уже можно:
заблокированные блоки пропускает, недогруженные продолжает с курсора, загруженные сегодня не трогает.
Каждая страница пишется в ClickHouse сразу, поэтому блокировка посреди выгрузки ничего не теряет.
Блокировка WB — не ошибка: задача не падает. Если блок так и не догрузился, через сутки это видно в
проверке свежести витрин (DAG rizottoaria__lire_marts) и в Telegram.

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
    def __init__(self, url: str, wait: float):
        super().__init__(f"{url}: WB просит ждать {wait:.0f} с")
        self.wait = wait


class WB:
    """Запросы к WB. Короткие паузы (≤ max_wait) выжидает сам, длинные блокировки отдаёт наверх (RateLimited)."""

    def __init__(self, token: str):
        import requests

        self.s = requests.Session()
        self.s.headers["Authorization"] = token
        self.last_headers: dict = {}

    def call(self, method: str, url: str, max_wait: float = 65, **kw):
        import time

        for _ in range(6):
            r = self.s.request(method, url, timeout=300, **kw)
            self.last_headers = r.headers
            if r.status_code == 429:
                wait = float(r.headers.get("X-Ratelimit-Retry") or r.headers.get("X-Ratelimit-Reset") or 60)
                print(f"429 {url.split('/api/')[-1]}: ждать {wait:.0f} с")
                if wait > max_wait:
                    raise RateLimited(url, wait)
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

    def pause(self, url: str, min_sleep: float = 61) -> None:
        """Пауза перед следующей страницей. Если лимит исчерпан надолго (базовый токен) — RateLimited."""
        import time

        h = self.last_headers
        if str(h.get("X-Ratelimit-Remaining", "1")) == "0":
            reset = float(h.get("X-Ratelimit-Reset") or h.get("X-Ratelimit-Retry") or min_sleep)
            if reset > 90:
                raise RateLimited(url, reset)
            time.sleep(max(reset + 1, min_sleep))
        else:
            time.sleep(min_sleep)


def _json(x: dict) -> str:
    import json

    return json.dumps(x, ensure_ascii=False)


def _dt(v):
    return v[:19].replace("T", " ") if v and not v.startswith("0001") else None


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


def realization_row(cab: str, x: dict) -> dict:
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
    return row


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


STATE_DDL = (f"CREATE TABLE IF NOT EXISTS {DB}.wb_api_state (cabinet LowCardinality(String), block LowCardinality(String), "
             "next_allowed_at DateTime('UTC'), cursor String, done_day Date, note String, "
             "updated_at DateTime64(3, 'UTC') DEFAULT now64(3)) ENGINE = ReplacingMergeTree(updated_at) "
             "ORDER BY (cabinet, block) COMMENT 'WB: состояние загрузки по блокам (блокировки, курсоры). "
             "DAG rizottoaria__lire_wb'")
STAT_PAGE = 80000
REAL_PAGE = 100000


class State:
    def __init__(self, ch: "CH", cabinet: str):
        import json

        self.ch, self.cab = ch, cabinet
        self.rows = {}
        for line in ch.q(f"SELECT block, toString(next_allowed_at), cursor, toString(done_day), note "
                         f"FROM {DB}.wb_api_state FINAL WHERE cabinet = '{cabinet}' FORMAT JSONCompactEachRow").splitlines():
            b, nxt, cur, done, note = json.loads(line)
            self.rows[b] = {"next": nxt, "cursor": cur, "done": done, "note": note}

    def get(self, block: str) -> dict:
        return self.rows.get(block, {"next": "1970-01-01 00:00:00", "cursor": "", "done": "1970-01-01", "note": ""})

    def save(self, block: str, **kw) -> None:
        st = dict(self.get(block), **kw)
        self.rows[block] = st
        self.ch.insert("wb_api_state", [{"cabinet": self.cab, "block": block, "next_allowed_at": st["next"],
                                          "cursor": st["cursor"], "done_day": st["done"], "note": st["note"][:500]}])


def _utc_now() -> datetime:
    from datetime import timezone

    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def load_stat(wb: WB, ch: "CH", state: State, cabinet: str, kind: str, table: str, conv, today: str) -> str:
    st = state.get(kind)
    if st["done"] == today and not st["cursor"]:
        return "уже загружено сегодня"
    since = st["cursor"]
    if not since:
        last = ch.q(f"SELECT toString(max(last_change_date) - INTERVAL 1 DAY) FROM {DB}.{table} "
                    f"WHERE cabinet = '{cabinet}' HAVING count() > 0").strip()
        since = last.replace(" ", "T") if last else START_DATE
    total = 0
    while True:
        page = wb.call("GET", f"{STAT}/{kind}", params={"dateFrom": since}) or []
        if page:
            ch.insert(table, [conv(cabinet, x) for x in page])
            total += len(page)
        if len(page) < STAT_PAGE:
            ch.q(f"OPTIMIZE TABLE {DB}.{table} FINAL")
            state.save(kind, cursor="", done=today, note=f"{total} строк")
            return f"{total} строк, догружено"
        since = page[-1]["lastChangeDate"]
        state.save(kind, cursor=since, note=f"выгрузка по страницам, последняя с {since}")
        wb.pause(f"{STAT}/{kind}")


def load_realization(wb: WB, ch: "CH", state: State, cabinet: str, today: str) -> str:
    import json

    st = state.get("realization")
    if st["done"] == today and not st["cursor"]:
        return "уже загружено сегодня"
    if st["cursor"]:
        cur = json.loads(st["cursor"])
    else:
        last = ch.q(f"SELECT max(date_to) FROM {DB}.wb_realization WHERE cabinet = '{cabinet}' HAVING count() > 0").strip()
        since = str(min(date.fromisoformat(last), date.fromisoformat(today)) - timedelta(days=REALIZATION_DAYS)) \
            if last else START_DATE
        cur = {"since": since, "till": today, "rrd": 0}
    total = 0
    while True:
        page = wb.call("POST", FINANCE, json={"dateFrom": cur["since"], "dateTo": cur["till"], "limit": REAL_PAGE,
                                              "rrdId": cur["rrd"], "period": "weekly"}) or []
        if page:
            ch.insert("wb_realization", [realization_row(cabinet, x) for x in page])
            total += len(page)
        if len(page) < REAL_PAGE:  # последняя страница: лишний запрос до 204 не тратим
            ch.q(f"OPTIMIZE TABLE {DB}.wb_realization FINAL")
            state.save("realization", cursor="", done=today, note=f"{total} строк с {cur['since']}")
            return f"{total} строк с {cur['since']}, догружено"
        cur["rrd"] = page[-1]["rrdId"]
        state.save("realization", cursor=json.dumps(cur), note=f"выгрузка по страницам, rrdId {cur['rrd']}")
        wb.pause(FINANCE)


def load_stock(wb: WB, ch: "CH", state: State, cabinet: str, today: str, snapshot_at: str) -> str:
    if state.get("stock")["done"] == today:
        return "уже загружено сегодня"
    stock = remains_rows(wb, cabinet, snapshot_at)
    ch.q(f"DELETE FROM {DB}.wb_stock_daily WHERE snapshot_at = '{snapshot_at}' AND cabinet = '{cabinet}'")
    ch.insert("wb_stock_daily", stock)
    state.save("stock", cursor="", done=today, note=f"{len(stock)} строк")
    return f"{len(stock)} строк"


def load_supplies(wb: WB, ch: "CH", state: State, cabinet: str, today: str) -> str:
    if state.get("supplies")["done"] == today:
        return "уже загружено сегодня"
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
    state.save("supplies", cursor="", done=today, note=f"{len(heads)} поставок, товары у {len(refreshed)}")
    return f"{len(heads)} поставок, товары перечитаны у {len(refreshed)} ({len(goods)} строк)"


def run(cab: str, token: str, ch: "CH", snapshot_at: str) -> list[str]:
    """Один проход по блокам. Возвращает список блоков, упавших с настоящей ошибкой (не лимитом)."""
    wb = WB(token)
    cabinet = cab.lower()
    for t in DDL:
        ch.q(_ddl(t))
    ch.q(STATE_DDL)
    state = State(ch, cabinet)
    today = snapshot_at[:10]
    blocks = [
        ("sales", lambda: load_stat(wb, ch, state, cabinet, "sales", "wb_sales", sale_row, today)),
        ("orders", lambda: load_stat(wb, ch, state, cabinet, "orders", "wb_orders", order_row, today)),
        ("realization", lambda: load_realization(wb, ch, state, cabinet, today)),
        ("stock", lambda: load_stock(wb, ch, state, cabinet, today, snapshot_at)),
        ("supplies", lambda: load_supplies(wb, ch, state, cabinet, today)),
    ]
    errors = []
    for block, fn in blocks:
        nxt = state.get(block)["next"]
        now = _utc_now()
        if nxt > now.strftime("%Y-%m-%d %H:%M:%S"):
            print(f"{cabinet} {block}: WB заблокировал до {nxt} UTC, пропуск")
            continue
        try:
            print(f"{cabinet} {block}: {fn()}")
        except RateLimited as e:
            until = (now + timedelta(seconds=e.wait + 60)).strftime("%Y-%m-%d %H:%M:%S")
            state.save(block, next=until)
            print(f"{cabinet} {block}: лимит WB, следующая попытка после {until} UTC ({e})")
        except Exception as e:  # noqa: BLE001 — один блок не должен ронять остальные
            import traceback

            traceback.print_exc()
            errors.append(f"{block}: {type(e).__name__}: {e}"[:400])
    return errors


@dag(
    dag_id="rizottoaria__lire_wb",
    schedule="5 * * * *",
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "wb", "clickhouse"],
    default_args={"retries": 0, "on_failure_callback": on_task_failure},
    doc_md=__doc__,
)
def lire_wb():

    @task(execution_timeout=timedelta(minutes=55))
    def load_wb(logical_date=None, dag_run=None) -> None:
        from datetime import timezone

        from airflow.sdk import Variable

        snap = (logical_date or dag_run.run_after).astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        ch = CH(Variable.get("CH_DBT_PASSWORD"))
        found, errors = 0, []
        for cab in CABINETS:
            token = Variable.get(f"WB_TOKEN_{cab}", default=None)
            if token:
                found += 1
                errors += [f"{cab}: {e}" for e in run(cab, token, ch, snap.strftime("%Y-%m-%d %H:%M:%S"))]
        if not found:
            raise RuntimeError("Нет ни одного WB_TOKEN_<КАБИНЕТ> в Variables")
        if errors:
            raise RuntimeError("Ошибки загрузки WB: " + "; ".join(errors))

    load_wb()


lire_wb()
