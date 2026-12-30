"""
rizottoaria__lire_gsheets

Google Таблица поставок Анютина/Лире («Поставки на МП», владелец anutina) в ClickHouse на 185, база lire.
Таблица забирается целиком (xlsx) по ссылке «у кого есть ссылка — читатель», ключи Google не нужны.
Если доступ по ссылке закроют, загрузка упадёт с 401/403 — тогда нужен сервисный аккаунт.

Запуск раз в день в 00:00 UTC. Каждый прогон — датированный срез всех листов:
- lire.gs_rows — snapshot_at (UTC) × лист × строка. data — Map «заголовок колонки → значение» (строки),
  raw — значения по порядку колонок. Баркоды, OzonID, номера поставок — текстом без «.0».
  Даты — YYYY-MM-DD. Заголовок листа — первая непустая строка; повторные строки заголовка
  (у Ozon их две) пропускаются. Пустой заголовок → col_<буква>, повтор → имя_2.
  Повторный прогон за тот же snapshot_at заменяет срез.
Вьюхи на последний срез (cabinet: anutina / lire по названию листа):
- lire.v_gs_shipments_ozon — листы «Отгрузки Ozon», «Отгрузки OZON Лире»
- lire.v_gs_shipments_wb   — «Отгрузки WB», «Отгрузки WB Лире»
- lire.v_gs_shipments_ym   — «Отгрузки ЯМ»
- lire.v_gs_cost           — «Себест»
Креды: Variable CH_DBT_PASSWORD (CH-юзер dbt). ID таблицы можно сменить в Variable LIRE_GSHEET_ID.
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task

SHEET_ID = "1_4U9-E2KJ3N-H7AG5AS-mAZger4Ys2KLFpypRpbXQ_o"
CH_URL = "http://clickhouse:8123/"
DB = "lire"

ROWS_DDL = (
    f"CREATE TABLE IF NOT EXISTS {DB}.gs_rows (snapshot_at DateTime('UTC'), sheet LowCardinality(String), "
    "row_num UInt32, data Map(String, String), raw Array(String), "
    "_loaded_at DateTime64(3, 'UTC') DEFAULT now64(3)) ENGINE = MergeTree ORDER BY (snapshot_at, sheet, row_num) "
    "COMMENT 'Google Таблица поставок: датированные срезы всех листов. DAG rizottoaria__lire_gsheets'")

LAST = f"(SELECT max(snapshot_at) FROM {DB}.gs_rows)"


def _d(col: str) -> str:
    return f"toDate32OrNull(data['{col}'])"


def _n(col: str) -> str:
    return f"toFloat64OrNull(replaceAll(data['{col}'], ',', '.'))"


CABINET = "if(sheet ILIKE '%Лире%', 'lire', 'anutina')"
VIEWS = {
    "v_gs_shipments_ozon": f"""
        SELECT snapshot_at, sheet, row_num, {CABINET} AS cabinet,
               data['Номер поставки'] AS supply_number, data['Склад хранения'] AS warehouse,
               data['OzonID'] AS ozon_id, data['Артикул'] AS article, data['Наименование товара'] AS name,
               {_n('В поставке (шт.)')} AS qty, {_n('Объем (л.)')} AS volume_l,
               {_d('Дата перемещения')} AS move_date, {_d('Дата забора груза')} AS pickup_date,
               {_d('Дата авизации')} AS advice_date, {_d('Дата прихода факт')} AS arrival_date,
               data['*доп'] AS extra
        FROM {DB}.gs_rows WHERE snapshot_at = {LAST} AND sheet IN ('Отгрузки Ozon', 'Отгрузки OZON Лире')""",
    "v_gs_shipments_wb": f"""
        SELECT snapshot_at, sheet, row_num, {CABINET} AS cabinet,
               data['Баркод'] AS barcode, {_n('Количество, шт.')} AS qty, data['Предмет'] AS subject,
               data['Артикул поставщика'] AS supplier_article, data['Бренд'] AS brand, data['Размер'] AS size,
               data['Цвет'] AS color, data['Склад'] AS warehouse, data['Номер поставки'] AS supply_number,
               {_d('Дата перемещения')} AS move_date, {_d('Дата забора груза')} AS pickup_date,
               {_d('Дата авизации')} AS advice_date, {_d('Дата прихода факт')} AS arrival_date,
               data['название ТК'] AS carrier, data['Перенаправления'] AS redirects, data['*доп.'] AS extra
        FROM {DB}.gs_rows WHERE snapshot_at = {LAST} AND sheet IN ('Отгрузки WB', 'Отгрузки WB Лире')""",
    "v_gs_shipments_ym": f"""
        SELECT snapshot_at, sheet, row_num, 'anutina' AS cabinet,
               data['Склад хранения'] AS warehouse, data['Номер поставки'] AS supply_number,
               data['SKU на Яндексе'] AS ym_sku, data['Название на Яндексе'] AS name, data['Штрихкоды'] AS barcode,
               {_n('Заявлено, шт')} AS qty, {_d('Дата перемещения')} AS move_date,
               {_d('Дата забора груза')} AS pickup_date, {_d('Дата авизации')} AS advice_date,
               {_d('Дата прихода факт')} AS arrival_date
        FROM {DB}.gs_rows WHERE snapshot_at = {LAST} AND sheet = 'Отгрузки ЯМ'""",
    "v_gs_cost": f"""
        SELECT snapshot_at, row_num, data['Арт. продавца WB'] AS wb_article, data['Размер'] AS size,
               data['Баркод'] AS barcode, data['Арт. продавца OZ'] AS ozon_article, data['Статус'] AS status,
               {_n('Себестоимость')} AS cost_rub
        FROM {DB}.gs_rows WHERE snapshot_at = {LAST} AND sheet = 'Себест'""",
}

BUILTIN_DATE_FMTS = set(range(14, 23)) | {45, 46, 47}


def _col_index(ref: str) -> int:
    n = 0
    for ch in ref:
        if ch.isalpha():
            n = n * 26 + ord(ch.upper()) - 64
        else:
            break
    return n - 1


def _col_letter(i: int) -> str:
    s = ""
    i += 1
    while i:
        i, r = divmod(i - 1, 26)
        s = chr(65 + r) + s
    return s


def _is_date_fmt(code: str) -> bool:
    import re

    code = re.sub(r'"[^"]*"|\[[^\]]*\]|\\.', "", code).lower()
    return bool(re.search(r"[dy]|m{1,4}(?![^;]*[hs])", code)) and "0" not in code.replace("00", "")


def _fmt_number(v: str, is_date: bool) -> str:
    x = float(v)
    if is_date:
        d = datetime(1899, 12, 30) + timedelta(days=x)
        return d.strftime("%Y-%m-%d") if d.hour == d.minute == 0 else d.strftime("%Y-%m-%d %H:%M:%S")
    if x.is_integer() and abs(x) < 1e18:
        return str(int(x))
    return repr(x)


def parse_xlsx(content: bytes) -> dict[str, list[list[str]]]:
    """Все листы книги как списки строк (значения — строки). Только стандартная библиотека."""
    import io
    import posixpath
    import zipfile
    import xml.etree.ElementTree as ET

    ns = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
          "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
          "rel": "http://schemas.openxmlformats.org/package/2006/relationships"}
    z = zipfile.ZipFile(io.BytesIO(content))

    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", ns):
            shared.append("".join(t.text or "" for t in si.iter(f"{{{ns['m']}}}t")))

    styles = ET.fromstring(z.read("xl/styles.xml"))
    custom = {int(f.get("numFmtId")): f.get("formatCode", "")
              for f in styles.findall("m:numFmts/m:numFmt", ns)}
    date_xf = []
    for xf in styles.findall("m:cellXfs/m:xf", ns):
        fid = int(xf.get("numFmtId", 0))
        date_xf.append(fid in BUILTIN_DATE_FMTS or (fid in custom and _is_date_fmt(custom[fid])))

    rels = {r.get("Id"): r.get("Target") for r in
            ET.fromstring(z.read("xl/_rels/workbook.xml.rels")).findall("rel:Relationship", ns)}
    out = {}
    for sh in ET.fromstring(z.read("xl/workbook.xml")).findall("m:sheets/m:sheet", ns):
        target = rels[sh.get(f"{{{ns['r']}}}id")]
        path = target.lstrip("/") if target.startswith("/") else posixpath.normpath(posixpath.join("xl", target))
        rows = []
        for row in ET.fromstring(z.read(path)).iter(f"{{{ns['m']}}}row"):
            cells = {}
            for c in row.findall("m:c", ns):
                t, s = c.get("t"), int(c.get("s", 0))
                v = c.find("m:v", ns)
                if t == "inlineStr":
                    val = "".join(x.text or "" for x in c.iter(f"{{{ns['m']}}}t"))
                elif v is None or v.text is None:
                    continue
                elif t == "s":
                    val = shared[int(v.text)]
                elif t in ("str", "e"):
                    val = v.text
                elif t == "b":
                    val = "TRUE" if v.text == "1" else "FALSE"
                else:
                    val = _fmt_number(v.text, s < len(date_xf) and date_xf[s])
                cells[_col_index(c.get("r"))] = val.strip()
            if any(cells.values()):
                width = max(cells) + 1
                rows.append([cells.get(i, "") for i in range(width)])
            else:
                rows.append([])
        out[sh.get("name")] = rows
    return out


def to_rows(sheets: dict[str, list[list[str]]], snapshot_at: str) -> list[dict]:
    result = []
    for name, rows in sheets.items():
        header_idx = next((i for i, r in enumerate(rows) if any(r)), None)
        if header_idx is None:
            continue
        header, seen = [], {}
        for i, h in enumerate(rows[header_idx]):
            h = h or f"col_{_col_letter(i)}"
            seen[h] = seen.get(h, 0) + 1
            header.append(h if seen[h] == 1 else f"{h}_{seen[h]}")
        first = rows[header_idx][0] if rows[header_idx] else ""
        for i, r in enumerate(rows[header_idx + 1:], start=header_idx + 2):
            if not any(r) or (first and r and r[0] == first):
                continue
            data = {}
            for j, v in enumerate(r):
                if v:
                    data[header[j] if j < len(header) else f"col_{_col_letter(j)}"] = v
            result.append({"snapshot_at": snapshot_at, "sheet": name, "row_num": i, "data": data, "raw": r})
    return result


def load(snapshot_at: str, sheet_id: str, password: str) -> None:
    import json

    import requests

    r = requests.get(f"https://docs.google.com/spreadsheets/d/{sheet_id}/export", params={"format": "xlsx"},
                     timeout=300)
    if r.status_code != 200 or not r.content.startswith(b"PK"):
        raise RuntimeError(f"Google Таблица недоступна по ссылке: {r.status_code} {r.text[:200]}")
    sheets = parse_xlsx(r.content)
    rows = to_rows(sheets, snapshot_at)

    def ch(query, data=None):
        resp = requests.post(CH_URL, params={"query": query}, data=data, auth=("dbt", password), timeout=300)
        if resp.status_code != 200:
            raise RuntimeError(f"CH error {resp.status_code}: {resp.text[:500]}")

    ch(ROWS_DDL)
    ch(f"DELETE FROM {DB}.gs_rows WHERE snapshot_at = '{snapshot_at}'")
    for i in range(0, len(rows), 20000):
        body = "\n".join(json.dumps(x, ensure_ascii=False) for x in rows[i:i + 20000]).encode("utf-8")
        ch(f"INSERT INTO {DB}.gs_rows FORMAT JSONEachRow", body)
    for name, sql in VIEWS.items():
        ch(f"CREATE OR REPLACE VIEW {DB}.{name} AS {sql}")
    for name in sheets:
        print(f"{name}: {sum(1 for x in rows if x['sheet'] == name)} строк")


@dag(
    dag_id="rizottoaria__lire_gsheets",
    schedule="0 0 * * *",
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "gsheets", "clickhouse"],
    default_args={"retries": 3, "retry_delay": timedelta(minutes=20)},
    doc_md=__doc__,
)
def lire_gsheets():

    @task(execution_timeout=timedelta(minutes=20))
    def load_sheet(logical_date=None) -> None:
        from datetime import timezone

        from airflow.sdk import Variable

        snap = logical_date.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        load(snap.strftime("%Y-%m-%d %H:%M:%S"), Variable.get("LIRE_GSHEET_ID", default=SHEET_ID),
             Variable.get("CH_DBT_PASSWORD"))

    load_sheet()


lire_gsheets()
