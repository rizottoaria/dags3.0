"""
rizottoaria__lire_keys

Ключи доступа проекта lire: работают ли и когда истекают. Раз в день в 03:50 UTC, до пересборки витрин.
Каждый ключ проверяется одним лёгким запросом к площадке, срок берётся там, где площадка его сообщает:
- WB: срок и категории зашиты в самом токене (JWT, поля exp и s);
- Ozon: POST /v1/roles отдаёт expires_at и роли ключа;
- Яндекс Маркет, МойСклад, Telegram: срока у ключа нет, проверяется только, что он работает;
- Google Таблицы: ключа нет, таблицы читаются по ссылке; проверяется, что выгрузка открывается.

Результат — lire.keys_status (история проверок) и вьюха lire.v_keys_latest (последняя проверка каждого ключа,
дней до истечения). Сами ключи никуда не пишутся. В Telegram уходит сообщение, если ключ не работает
или истекает в ближайшие ALERT_DAYS дней.
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from lire_alerts import on_task_failure, tg_send

CH_URL = "http://clickhouse:8123/"
DB = "lire"
CABINETS = ("ANUTINA", "LIRE")
ALERT_DAYS = 14
WB_BITS = {1: "Контент", 2: "Аналитика", 3: "Цены и скидки", 4: "Маркетплейс", 5: "Статистика", 6: "Продвижение",
           7: "Вопросы и отзывы", 9: "Чат с покупателями", 10: "Поставки", 11: "Возвраты", 12: "Документы",
           13: "Финансы", 16: "Пользователи", 30: "только чтение"}

DDL = [
    f"""CREATE TABLE IF NOT EXISTS {DB}.keys_status (
    checked_at DateTime('UTC'), key_name String, source LowCardinality(String), cabinet LowCardinality(String),
    variable String, scope String, account String, expires_at Nullable(DateTime('UTC')),
    status LowCardinality(String), http_status UInt16, note String)
ENGINE = MergeTree ORDER BY (variable, checked_at)
COMMENT 'Проверки ключей доступа lire: работает ли, срок действия. DAG rizottoaria__lire_keys'""",
    f"""CREATE OR REPLACE VIEW {DB}.v_keys_latest AS
SELECT key_name, source, cabinet, variable, scope, account, expires_at,
       if(expires_at IS NULL, NULL, dateDiff('day', today(), toDate(expires_at))) AS days_left,
       multiIf(status != 'работает', status,
               expires_at IS NULL, 'работает, бессрочный',
               dateDiff('day', today(), toDate(expires_at)) <= {ALERT_DAYS}, 'скоро истекает',
               'работает') AS state,
       http_status, note, checked_at
FROM {DB}.keys_status
WHERE (variable, checked_at) IN (SELECT variable, max(checked_at) FROM {DB}.keys_status GROUP BY variable)""",
]


def _var(name: str):
    from airflow.sdk import Variable

    return Variable.get(name, default=None)


def _row(key_name, source, cabinet, variable, **kw) -> dict:
    return {"key_name": key_name, "source": source, "cabinet": cabinet, "variable": variable,
            "scope": kw.get("scope", ""), "account": kw.get("account", ""), "expires_at": kw.get("expires_at"),
            "status": kw.get("status", "работает"), "http_status": kw.get("http_status", 0),
            "note": kw.get("note", "")}


def _status(code: int) -> str:
    if code == 200:
        return "работает"
    if code in (401, 403):
        return "не работает"
    if code == 429:
        return "нет ответа (лимит)"
    return f"нет ответа ({code})"


def check_wb(cab: str, token: str) -> dict:
    import base64
    import json

    import requests

    p = token.split(".")[1]
    claims = json.loads(base64.urlsafe_b64decode(p + "=" * (-len(p) % 4)))
    exp = datetime.utcfromtimestamp(int(claims["exp"]))
    scope = ", ".join(v for b, v in sorted(WB_BITS.items()) if int(claims.get("s", 0)) >> b & 1)
    r = requests.get("https://common-api.wildberries.ru/api/v1/seller-info", headers={"Authorization": token}, timeout=60)
    acc = ""
    if r.status_code == 200:
        j = r.json()
        acc = f"{j.get('name', '')} ({j.get('tradeMark', '')})"
    return _row(f"WB {cab}", "WB", cab, f"WB_TOKEN_{cab}", scope=scope, account=acc, expires_at=exp,
                status=_status(r.status_code), http_status=r.status_code)


def check_ozon(cab: str, cid: str, key: str) -> dict:
    import requests

    r = requests.post("https://api-seller.ozon.ru/v1/roles", headers={"Client-Id": cid, "Api-Key": key}, json={},
                      timeout=60)
    exp, scope = None, ""
    if r.status_code == 200:
        j = r.json()
        if j.get("expires_at"):
            exp = datetime.fromisoformat(j["expires_at"].replace("Z", "+00:00")).replace(tzinfo=None, microsecond=0)
        scope = ", ".join(x.get("name", "") for x in j.get("roles", []))
    return _row(f"Ozon {cab}", "Ozon", cab, f"OZON_API_KEY_{cab}", scope=scope, account=f"Client-Id {cid}",
                expires_at=exp, status=_status(r.status_code), http_status=r.status_code)


def check_ym(cab: str, key: str) -> dict:
    import requests

    r = requests.post("https://api.partner.market.yandex.ru/v2/auth/token", headers={"Api-Key": key}, timeout=60)
    name, scope = "", ""
    if r.status_code == 200:
        k = r.json().get("result", {}).get("apiKey", {})
        name, scope = k.get("name", ""), ", ".join(k.get("authScopes", []))
    return _row(f"Яндекс Маркет {cab}", "Яндекс Маркет", cab, f"YM_API_KEY_{cab}", scope=scope,
                account=f"ключ «{name}»" if name else "", status=_status(r.status_code), http_status=r.status_code,
                note="срок у ключа Маркета не задан")


def check_ms(token: str) -> dict:
    import requests

    r = requests.get("https://api.moysklad.ru/api/remap/1.2/context/employee",
                     headers={"Authorization": f"Bearer {token}", "Accept-Encoding": "gzip"}, timeout=60)
    acc = r.json().get("name", "") if r.status_code == 200 else ""
    return _row("МойСклад", "МойСклад", "", "MOYSKLAD_TOKEN", account=f"сотрудник «{acc}»" if acc else "",
                status=_status(r.status_code), http_status=r.status_code,
                note="бессрочный; перестаёт работать при смене пароля сотрудника")


def check_tg(token: str) -> dict:
    import requests

    r = requests.get(f"https://api.telegram.org/bot{token}/getMe", timeout=30)
    acc = "@" + r.json().get("result", {}).get("username", "") if r.status_code == 200 else ""
    return _row("Telegram-бот алертов", "Telegram", "", "LIRE_TG_BOT_TOKEN", account=acc,
                status=_status(r.status_code), http_status=r.status_code, note="бессрочный")


def check_gsheet(name: str, variable: str, sheet_id: str) -> dict:
    import requests

    r = requests.get(f"https://docs.google.com/spreadsheets/d/{sheet_id}/export", params={"format": "xlsx"},
                     timeout=120, stream=True)
    r.close()
    return _row(name, "Google Таблицы", "", variable, scope="чтение по ссылке", status=_status(r.status_code),
                http_status=r.status_code, note="ключа нет: таблица открыта по ссылке")


def run(password: str, now: str) -> list[dict]:
    import json

    import requests
    from lire_gsheets import PLAN_FACT_ID, SHEET_ID

    def q(sql: str, data: bytes | None = None) -> None:
        r = requests.post(CH_URL, params={"query": sql}, data=data, auth=("dbt", password), timeout=120)
        if r.status_code != 200:
            raise RuntimeError(f"ClickHouse {r.status_code}: {r.text[:500]}")

    checks = []
    for cab in CABINETS:
        if _var(f"WB_TOKEN_{cab}"):
            checks.append(lambda cab=cab: check_wb(cab, _var(f"WB_TOKEN_{cab}")))
        if _var(f"OZON_API_KEY_{cab}"):
            checks.append(lambda cab=cab: check_ozon(cab, _var(f"OZON_CLIENT_ID_{cab}"), _var(f"OZON_API_KEY_{cab}")))
        if _var(f"YM_API_KEY_{cab}"):
            checks.append(lambda cab=cab: check_ym(cab, _var(f"YM_API_KEY_{cab}")))
    checks += [lambda: check_ms(_var("MOYSKLAD_TOKEN")), lambda: check_tg(_var("LIRE_TG_BOT_TOKEN")),
               lambda: check_gsheet("Google: Поставки на МП", "LIRE_GSHEET_ID", _var("LIRE_GSHEET_ID") or SHEET_ID),
               lambda: check_gsheet("Google: План-Факт Anutina", "LIRE_PLAN_FACT_ID",
                                    _var("LIRE_PLAN_FACT_ID") or PLAN_FACT_ID)]
    rows = []
    for fn in checks:
        try:
            row = fn()
        except Exception as e:  # noqa: BLE001 — одна площадка не должна ронять проверку остальных
            row = _row(getattr(fn, "__name__", "?"), "?", "", "?", status="ошибка проверки", note=str(e)[:300])
        row["checked_at"] = now
        if row["expires_at"] is not None:
            row["expires_at"] = row["expires_at"].strftime("%Y-%m-%d %H:%M:%S")
        rows.append(row)
        print(row["key_name"], row["status"], row["expires_at"])
    for d in DDL:
        q(d)
    q(f"INSERT INTO {DB}.keys_status FORMAT JSONEachRow",
      "\n".join(json.dumps(r, ensure_ascii=False) for r in rows).encode())
    return rows


@dag(
    dag_id="rizottoaria__lire_keys",
    schedule="50 3 * * *",
    start_date=datetime(2027, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "keys", "clickhouse"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10), "on_failure_callback": on_task_failure},
    doc_md=__doc__,
)
def lire_keys():

    @task(execution_timeout=timedelta(minutes=10))
    def check_keys() -> None:
        from airflow.sdk import Variable

        now = datetime.utcnow().replace(microsecond=0)
        rows = run(Variable.get("CH_DBT_PASSWORD"), now.strftime("%Y-%m-%d %H:%M:%S"))
        bad = []
        for r in rows:
            if r["status"] == "не работает" or r["status"] == "ошибка проверки":
                bad.append(f"• {r['key_name']}: {r['status']} (HTTP {r['http_status']})")
            elif r["expires_at"]:
                left = (datetime.fromisoformat(r["expires_at"]) - now).days
                if left <= ALERT_DAYS:
                    bad.append(f"• {r['key_name']}: истекает {r['expires_at'][:10]}, осталось {left} дн.")
        if bad:
            tg_send("🔑 <b>lire: ключи доступа</b>\n" + "\n".join(bad)
                    + "\nНовый ключ вводится скриптом set_marketplace_keys.ps1 (МойСклад — set_moysklad_token.ps1).")

    check_keys()


lire_keys()
