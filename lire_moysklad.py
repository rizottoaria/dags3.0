"""
rizottoaria__lire_moysklad

Выгрузка МоегоСклада (аккаунт Анютина, JSON API 1.2) в ClickHouse на 185, база lire.
Запуск раз в день в 00:00 UTC. Остатки снимаются на этот момент (03:00 МСК).

Справочники (полная перезаливка каждый прогон, подмена через EXCHANGE TABLES):
- lire.ms_organization      — юрлица
- lire.ms_store             — склады, включая архивные
- lire.ms_productfolder     — группы товаров
- lire.ms_uom               — пользовательские единицы измерения (системные, вроде «шт», сюда не входят)
- lire.ms_assortment        — товары, модификации и комплекты: коды, артикулы, баркоды (Array(String)), цены в рублях
- lire.ms_bundle_components — состав комплектов
- lire.ms_processingplan, lire.ms_processingplan_items — техкарты сборки и их материалы/продукты

Документы:
- lire.ms_documents          — шапки документов всех типов из DOC_TYPES. Перезаливаются целиком каждый прогон,
                               поэтому удалённые в МоёмСкладе документы исчезают и отсюда.
- lire.ms_document_positions — позиции. Перечитываются только у документов, изменённых с прошлого прогона
                               (с запасом в сутки), у удалённых документов позиции удаляются.
                               role: '' для обычных позиций, 'product'/'material' у техопераций.

Остатки:
- lire.ms_stock_daily — склад × товар/модификация на момент snapshot_at (UTC), только ненулевые
                        (отрицательные остатки тоже есть). cost_price_rub — себестоимость единицы
                        по МоемуСкладу, она своя на каждом складе. У складов-папок (например,
                        «Транзитные») только собственный остаток, без дочерних складов: сумма по
                        складам не задваивается. Повторный прогон за тот же момент заменяет срез.
                        Историю можно дозалить: airflow dags backfill с нужными датами,
                        МойСклад отдаёт остатки и себестоимость на прошлый момент.

Даты из МоегоСклада (moment, updated) в часовом поясе аккаунта: Europe/Moscow. Суммы в рублях.
Креды: Variable MOYSKLAD_TOKEN (кладёт скрипт set_moysklad_token.ps1), CH_DBT_PASSWORD (CH-юзер dbt).
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from lire_alerts import on_task_failure

API = "https://api.moysklad.ru/api/remap/1.2"
CH_URL = "http://clickhouse:8123/"
DB = "lire"
MS_TZ = "Europe/Moscow"

# документы и их коллекции позиций (role, поле)
DOC_TYPES = {
    "supply": [("", "positions")],
    "demand": [("", "positions")],
    "move": [("", "positions")],
    "enter": [("", "positions")],
    "loss": [("", "positions")],
    "inventory": [("", "positions")],
    "salesreturn": [("", "positions")],
    "customerorder": [("", "positions")],
    "processing": [("product", "products"), ("material", "materials")],
}

LOADED = "_loaded_at DateTime64(3, 'UTC') DEFAULT now64(3)"
MSDT = f"DateTime64(3, '{MS_TZ}')"
TABLES = {
    "ms_organization": (
        f"id String, name String, legal_title String, inn String, archived UInt8, updated {MSDT}, json String",
        "id", "MoySklad: юрлица"),
    "ms_store": (
        f"id String, name String, path_name String, code String, external_code String, parent_id String, "
        f"archived UInt8, updated {MSDT}, json String",
        "id", "MoySklad: склады, включая архивные"),
    "ms_productfolder": (
        f"id String, name String, path_name String, code String, archived UInt8, updated {MSDT}",
        "id", "MoySklad: группы товаров"),
    "ms_uom": (
        f"id String, name String, code String, description String, updated {MSDT}",
        "id", "MoySklad: пользовательские единицы измерения"),
    "ms_assortment": (
        "id String, type LowCardinality(String), product_id String, name String, code String, article String, "
        "external_code String, path_name String, folder_id String, uom_id String, barcodes Array(String), "
        "characteristics String, archived UInt8, buy_price_rub Nullable(Float64), min_price_rub Nullable(Float64), "
        f"sale_price_rub Nullable(Float64), weight Float64, volume Float64, updated {MSDT}, json String",
        "id", "MoySklad: товары (product), модификации (variant, product_id = товар) и комплекты (bundle)"),
    "ms_bundle_components": (
        "bundle_id String, assortment_id String, assortment_type LowCardinality(String), quantity Float64",
        "(bundle_id, assortment_id)", "MoySklad: состав комплектов"),
    "ms_processingplan": (
        f"id String, name String, path_name String, archived UInt8, cost_rub Nullable(Float64), "
        f"updated {MSDT}, json String",
        "id", "MoySklad: техкарты"),
    "ms_processingplan_items": (
        "plan_id String, role LowCardinality(String), item_id String, assortment_id String, "
        "assortment_type LowCardinality(String), quantity Float64",
        "(plan_id, role, item_id)", "MoySklad: материалы (material) и продукты (product) техкарт"),
    "ms_documents": (
        f"doc_type LowCardinality(String), id String, name String, moment {MSDT}, created {MSDT}, updated {MSDT}, "
        "applicable UInt8, organization_id String, agent_id String, store_id String, source_store_id String, "
        "target_store_id String, state_id String, sum_rub Float64, external_code String, description String, "
        "positions_count UInt32, json String",
        "(doc_type, id)", "MoySklad: шапки документов; перезаливаются целиком, удалённых нет"),
    "ms_stock_daily": (
        "snapshot_at DateTime('UTC'), snapshot_date Date, store_id String, assortment_id String, "
        "assortment_type LowCardinality(String), name String, code String, article String, uom_name String, "
        "stock Float64, reserve Float64, in_transit Float64, quantity Float64, cost_price_rub Float64, "
        "sale_price_rub Float64, stock_days Nullable(Float64)",
        "(snapshot_at, store_id, assortment_id)",
        "MoySklad: ненулевые остатки склад × товар на snapshot_at (UTC), себестоимость единицы в рублях"),
}
POSITIONS_DDL = (
    f"CREATE TABLE IF NOT EXISTS {DB}.ms_document_positions ("
    "doc_type LowCardinality(String), doc_id String, role LowCardinality(String), position_id String, "
    "assortment_id String, assortment_type LowCardinality(String), quantity Float64, price_rub Float64, "
    f"doc_updated {MSDT}, json String, {LOADED}) "
    "ENGINE = MergeTree ORDER BY (doc_type, doc_id, role, position_id) "
    "COMMENT 'MoySklad: позиции документов. DAG rizottoaria__lire_moysklad'")


def _ddl(table: str, name: str | None = None, engine: str = "MergeTree") -> str:
    cols, key, comment = TABLES[table]
    return (f"CREATE TABLE IF NOT EXISTS {DB}.{name or table} ({cols}, {LOADED}) ENGINE = {engine} "
            f"ORDER BY {key} COMMENT '{comment}. DAG rizottoaria__lire_moysklad'")


# ---------- МойСклад ----------

class MoySklad:
    def __init__(self, token: str):
        import requests

        self.s = requests.Session()
        self.s.headers.update({"Authorization": f"Bearer {token}", "Accept-Encoding": "gzip"})
        self.calls = 0

    def get(self, url: str, params: dict | None = None) -> dict:
        import time

        if not url.startswith("http"):
            url = f"{API}/{url}"
        for attempt in range(1, 8):
            r = self.s.get(url, params=params, timeout=120)
            self.calls += 1
            if r.status_code == 429:
                time.sleep(int(r.headers.get("X-Lognex-Retry-TimeInterval", 3000)) / 1000 + 0.5)
                continue
            if r.status_code >= 500:
                time.sleep(2 ** attempt)
                continue
            if r.status_code != 200:
                raise RuntimeError(f"МойСклад {r.status_code} {url}: {r.text[:500]}")
            return r.json()
        raise RuntimeError(f"МойСклад {url}: превышено число повторов")

    def rows(self, path: str, params: dict | None = None, limit: int = 1000):
        """Все строки коллекции, страницами по limit (с expand МойСклад даёт не больше 100)."""
        p = dict(params or {}, limit=limit, offset=0)
        while True:
            page = self.get(path, p)
            yield from page.get("rows", [])
            size = page.get("meta", {}).get("size", 0)
            p["offset"] += limit
            if p["offset"] >= size:
                return

    def nested(self, obj: dict, field: str) -> list[dict]:
        """Вложенная коллекция объекта: из expand, а если там не всё — дочитывает по ссылке."""
        coll = obj.get(field) or {}
        got = coll.get("rows")
        size = coll.get("meta", {}).get("size", 0)
        if got is not None and len(got) >= size:
            return got
        if not size:
            return []
        return list(self.rows(coll["meta"]["href"].split("?")[0], limit=1000))


def _id(ref: dict | None) -> str:
    if not ref:
        return ""
    return ref["meta"]["href"].split("?")[0].rstrip("/").rsplit("/", 1)[-1]


def _type(ref: dict | None) -> str:
    return (ref or {}).get("meta", {}).get("type", "")


def _rub(v) -> float | None:
    if v is None:
        return None
    if isinstance(v, dict):
        v = v.get("value")
    return None if v is None else round(v / 100, 4)


def _json(obj: dict, drop: tuple = ()) -> str:
    import json

    return json.dumps({k: v for k, v in obj.items() if k not in drop}, ensure_ascii=False)


ALL = {"filter": "archived=true;archived=false"}


def collect_dicts(ms: MoySklad) -> dict[str, list[dict]]:
    out = {t: [] for t in ("ms_organization", "ms_store", "ms_productfolder", "ms_uom", "ms_assortment",
                           "ms_bundle_components", "ms_processingplan", "ms_processingplan_items")}
    for o in ms.rows("entity/organization", ALL):
        out["ms_organization"].append({
            "id": o["id"], "name": o.get("name", ""), "legal_title": o.get("legalTitle", ""),
            "inn": o.get("inn", ""), "archived": int(o.get("archived", False)), "updated": o["updated"],
            "json": _json(o)})
    for s in ms.rows("entity/store", ALL):
        out["ms_store"].append({
            "id": s["id"], "name": s.get("name", ""), "path_name": s.get("pathName", ""),
            "code": s.get("code", ""), "external_code": s.get("externalCode", ""), "parent_id": _id(s.get("parent")),
            "archived": int(s.get("archived", False)), "updated": s["updated"], "json": _json(s)})
    for f in ms.rows("entity/productfolder", ALL):
        out["ms_productfolder"].append({
            "id": f["id"], "name": f.get("name", ""), "path_name": f.get("pathName", ""), "code": f.get("code", ""),
            "archived": int(f.get("archived", False)), "updated": f["updated"]})
    for u in ms.rows("entity/uom"):
        out["ms_uom"].append({"id": u["id"], "name": u.get("name", ""), "code": u.get("code", ""),
                              "description": u.get("description", ""), "updated": u["updated"]})

    def assortment(a: dict, kind: str, product_id: str) -> dict:
        sale = [p for p in a.get("salePrices", []) if p.get("value")]
        return {
            "id": a["id"], "type": kind, "product_id": product_id, "name": a.get("name", ""),
            "code": a.get("code", ""), "article": a.get("article", ""), "external_code": a.get("externalCode", ""),
            "path_name": a.get("pathName", ""), "folder_id": _id(a.get("productFolder")), "uom_id": _id(a.get("uom")),
            "barcodes": [str(v) for b in a.get("barcodes", []) for v in b.values()],
            "characteristics": "; ".join(f"{c.get('name')}: {c.get('value')}" for c in a.get("characteristics", [])),
            "archived": int(a.get("archived", False)), "buy_price_rub": _rub(a.get("buyPrice")),
            "min_price_rub": _rub(a.get("minPrice")), "sale_price_rub": _rub(sale[0]) if sale else None,
            "weight": a.get("weight", 0) or 0, "volume": a.get("volume", 0) or 0, "updated": a["updated"],
            "json": _json(a, ("components",))}

    for p in ms.rows("entity/product", ALL):
        out["ms_assortment"].append(assortment(p, "product", p["id"]))
    for v in ms.rows("entity/variant", ALL):
        out["ms_assortment"].append(assortment(v, "variant", _id(v.get("product"))))
    for b in ms.rows("entity/bundle", dict(ALL, expand="components"), limit=100):
        out["ms_assortment"].append(assortment(b, "bundle", b["id"]))
        for c in ms.nested(b, "components"):
            out["ms_bundle_components"].append({
                "bundle_id": b["id"], "assortment_id": _id(c.get("assortment")),
                "assortment_type": _type(c.get("assortment")), "quantity": c.get("quantity", 0)})
    for pp in ms.rows("entity/processingplan", dict(ALL, expand="products,materials"), limit=100):
        out["ms_processingplan"].append({
            "id": pp["id"], "name": pp.get("name", ""), "path_name": pp.get("pathName", ""),
            "archived": int(pp.get("archived", False)), "cost_rub": _rub(pp.get("cost")),
            "updated": pp["updated"], "json": _json(pp, ("products", "materials"))})
        for role, field in (("product", "products"), ("material", "materials")):
            for it in ms.nested(pp, field):
                out["ms_processingplan_items"].append({
                    "plan_id": pp["id"], "role": role, "item_id": it["id"],
                    "assortment_id": _id(it.get("assortment")), "assortment_type": _type(it.get("assortment")),
                    "quantity": it.get("quantity", 0)})
    return out


def _doc_row(doc_type: str, d: dict) -> dict:
    fields = DOC_TYPES[doc_type]
    return {
        "doc_type": doc_type, "id": d["id"], "name": d.get("name", ""), "moment": d.get("moment") or d["updated"],
        "created": d.get("created") or d["updated"], "updated": d["updated"],
        "applicable": int(d.get("applicable", True)), "organization_id": _id(d.get("organization")),
        "agent_id": _id(d.get("agent")),
        "store_id": _id(d.get("store") or d.get("productsStore")),
        "source_store_id": _id(d.get("sourceStore") or d.get("materialsStore")),
        "target_store_id": _id(d.get("targetStore") or d.get("productsStore")),
        "state_id": _id(d.get("state")), "sum_rub": _rub(d.get("sum")) or 0.0,
        "external_code": d.get("externalCode", ""), "description": d.get("description", ""),
        "positions_count": sum((d.get(f) or {}).get("meta", {}).get("size", 0) for _, f in fields),
        "json": _json(d, tuple(f for _, f in fields))}


def collect_documents(ms: MoySklad, since: dict[str, str]) -> tuple[list[dict], list[dict], set]:
    """Все шапки; позиции только у документов с updated >= since[doc_type] (нет ключа — у всех)."""
    headers, positions, refreshed = [], [], set()
    for doc_type, fields in DOC_TYPES.items():
        for d in ms.rows(f"entity/{doc_type}"):
            headers.append(_doc_row(doc_type, d))
        params = {"expand": ",".join(f for _, f in fields)}
        if doc_type in since:
            params["filter"] = f"updated>={since[doc_type]}"
        for d in ms.rows(f"entity/{doc_type}", params, limit=100):
            refreshed.add((doc_type, d["id"]))
            for role, field in fields:
                for p in ms.nested(d, field):
                    positions.append({
                        "doc_type": doc_type, "doc_id": d["id"], "role": role, "position_id": p["id"],
                        "assortment_id": _id(p.get("assortment")), "assortment_type": _type(p.get("assortment")),
                        "quantity": p.get("quantity", 0) or 0, "price_rub": _rub(p.get("price")) or 0.0,
                        "doc_updated": d["updated"], "json": _json(p, ("meta", "assortment"))})
        print(f"{doc_type}: обновлено документов {sum(1 for t, _ in refreshed if t == doc_type)}")
    return headers, positions, refreshed


def collect_stock(ms: MoySklad, snapshot_utc: datetime) -> list[dict]:
    from zoneinfo import ZoneInfo

    moment = snapshot_utc.astimezone(ZoneInfo(MS_TZ)).strftime("%Y-%m-%d %H:%M:%S")
    stores = list(ms.rows("entity/store", ALL))
    children = {s["id"]: [c["id"] for c in stores if _id(c.get("parent")) == s["id"]] for s in stores}
    # Отчёт по складу-родителю включает все дочерние склады. Собственный остаток родителя =
    # его итог минус итоги прямых потомков; себестоимость — из разницы стоимостей.
    total: dict[str, dict[str, dict]] = {}
    for s in stores:
        href = f"{API}/entity/store/{s['id']}"
        params = {"filter": f"moment={moment};store={href}", "groupBy": "variant", "stockMode": "nonEmpty"}
        total[s["id"]] = {_id(r): r for r in ms.rows("report/stock/all", params)}

    num = ("stock", "reserve", "inTransit", "quantity")
    rows = []
    for s in stores:
        for aid, r in total[s["id"]].items():
            own = {k: r.get(k, 0) or 0 for k in num}
            cost = _rub(r.get("price")) or 0.0
            if children[s["id"]]:
                value = own["stock"] * cost
                for c in children[s["id"]]:
                    cr = total[c].get(aid)
                    if cr:
                        for k in num:
                            own[k] -= cr.get(k, 0) or 0
                        value -= (cr.get("stock", 0) or 0) * (_rub(cr.get("price")) or 0.0)
                own = {k: round(v, 6) for k, v in own.items()}
                if not any(own[k] for k in ("stock", "reserve", "inTransit")):
                    continue
                cost = round(value / own["stock"], 4) if own["stock"] else cost
            rows.append({
                "snapshot_at": snapshot_utc.strftime("%Y-%m-%d %H:%M:%S"),
                "snapshot_date": snapshot_utc.strftime("%Y-%m-%d"), "store_id": s["id"],
                "assortment_id": aid, "assortment_type": _type(r), "name": r.get("name", ""),
                "code": r.get("code", ""), "article": r.get("article", ""),
                "uom_name": (r.get("uom") or {}).get("name", ""), "stock": own["stock"],
                "reserve": own["reserve"], "in_transit": own["inTransit"], "quantity": own["quantity"],
                "cost_price_rub": cost, "sale_price_rub": _rub(r.get("salePrice")) or 0.0,
                "stock_days": r.get("stockDays")})
    return rows


# ---------- ClickHouse ----------

class CH:
    def __init__(self, password: str):
        import requests

        self.s = requests.Session()
        self.s.auth = ("dbt", password)

    def q(self, query: str, data: bytes | None = None) -> str:
        r = self.s.post(CH_URL, params={"query": query, "date_time_input_format": "best_effort"},
                        data=data, timeout=600)
        if r.status_code != 200:
            raise RuntimeError(f"CH error {r.status_code}: {r.text[:500]}")
        return r.text

    def insert(self, table: str, rows: list[dict]) -> None:
        import json

        for i in range(0, len(rows), 20000):
            body = "\n".join(json.dumps(x, ensure_ascii=False) for x in rows[i:i + 20000]).encode("utf-8")
            self.q(f"INSERT INTO {DB}.{table} FORMAT JSONEachRow", body)

    def replace(self, table: str, rows: list[dict]) -> None:
        """Полная перезаливка: новая таблица рядом, затем атомарная подмена."""
        self.q(_ddl(table))
        self.q(f"DROP TABLE IF EXISTS {DB}.{table}__new")
        self.q(_ddl(table, f"{table}__new"))
        self.insert(f"{table}__new", rows)
        self.q(f"EXCHANGE TABLES {DB}.{table}__new AND {DB}.{table}")
        self.q(f"DROP TABLE {DB}.{table}__new")
        print(f"{table}: {len(rows)} строк")


def save_positions(ch: CH, positions: list[dict], refreshed: set) -> None:
    """Заменяет позиции перечитанных документов и чистит позиции удалённых.
    Списки id идут через промежуточные таблицы: в текст запроса тысячи id не влезают."""
    ch.q(POSITIONS_DDL)
    stage, ids = f"{DB}.ms_document_positions__stage", f"{DB}.ms_document_positions__ids"
    ch.q(f"DROP TABLE IF EXISTS {stage}")
    ch.q(f"DROP TABLE IF EXISTS {ids}")
    ch.q(f"CREATE TABLE {stage} AS {DB}.ms_document_positions")
    ch.q(f"CREATE TABLE {ids} (doc_id String) ENGINE = MergeTree ORDER BY doc_id")
    ch.insert("ms_document_positions__ids", [{"doc_id": i} for _, i in sorted(refreshed)])
    ch.insert("ms_document_positions__stage", positions)
    ch.q(f"DELETE FROM {DB}.ms_document_positions WHERE doc_id IN (SELECT doc_id FROM {ids})")
    ch.q(f"INSERT INTO {DB}.ms_document_positions SELECT * FROM {stage}")
    ch.q(f"DELETE FROM {DB}.ms_document_positions WHERE doc_id NOT IN (SELECT id FROM {DB}.ms_documents)")
    ch.q(f"DROP TABLE {stage}")
    ch.q(f"DROP TABLE {ids}")


@dag(
    dag_id="rizottoaria__lire_moysklad",
    schedule="0 0 * * *",
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "moysklad", "clickhouse"],
    default_args={"retries": 3, "retry_delay": timedelta(minutes=20), "on_failure_callback": on_task_failure},
    doc_md=__doc__,
)
def lire_moysklad():

    def clients():
        from airflow.sdk import Variable

        return MoySklad(Variable.get("MOYSKLAD_TOKEN")), CH(Variable.get("CH_DBT_PASSWORD"))

    @task(execution_timeout=timedelta(minutes=30))
    def dictionaries() -> None:
        ms, ch = clients()
        for table, rows in collect_dicts(ms).items():
            ch.replace(table, rows)
        print(f"запросов к МоемуСкладу: {ms.calls}")

    @task(execution_timeout=timedelta(minutes=30))
    def stock(logical_date=None, dag_run=None) -> None:
        from datetime import timezone

        ms, ch = clients()
        snap = (logical_date or dag_run.run_after).astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        rows = collect_stock(ms, snap)
        ch.q(_ddl("ms_stock_daily"))
        ch.q(f"DELETE FROM {DB}.ms_stock_daily WHERE snapshot_at = '{snap:%Y-%m-%d %H:%M:%S}'")
        ch.insert("ms_stock_daily", rows)
        print(f"ms_stock_daily {snap:%Y-%m-%d %H:%M} UTC: {len(rows)} строк, запросов {ms.calls}")

    @task(execution_timeout=timedelta(hours=2))
    def documents() -> None:
        import json

        ms, ch = clients()
        ch.q(POSITIONS_DDL)
        # водяной знак: последний updated загруженных позиций по типу минус сутки
        since = {}
        for line in ch.q(f"SELECT doc_type, toString(max(doc_updated) - INTERVAL 1 DAY) FROM "
                         f"{DB}.ms_document_positions GROUP BY doc_type FORMAT TSV").splitlines():
            t, ts = line.split("\t")
            since[t] = ts[:19]
        headers, positions, refreshed = collect_documents(ms, since)
        ch.replace("ms_documents", headers)
        save_positions(ch, positions, refreshed)
        print(f"ms_document_positions: +{len(positions)} строк у {len(refreshed)} документов, запросов {ms.calls}")

    dictionaries() >> stock() >> documents()


lire_moysklad()
