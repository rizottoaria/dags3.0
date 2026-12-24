"""
rizottoaria__engine_insights

Статистика живых слотов студии с Engine Insights (публичный API без ключа,
https://studio.engine.io/insights/developers) в ClickHouse на 185, база raw.

Таблицы:
- raw.engine_insights_games          — справочник игр: название, дата выпуска, RTP, max win. Ключ team, game.
- raw.engine_insights_game_daily     — игра × день: оборот, ставки, игроки.
- raw.engine_insights_studio_daily   — студия × день. Игроки уникальные по студии, сумма по играм может быть больше.
- raw.engine_insights_game_hourly    — игра × час: оборот и ставки. Игроков по часам API не отдаёт.
- raw.engine_insights_ranks          — места игр и студии (game = '') на конец дня day за периоды 1d/7d/30d.

Новые игры подхватываются сами из ответа по студии. Дни и часы UTC, суммы USD.
Каждый прогон перечитывает 90 дней по дням, поэтому пропуск прогона дневные данные не портит.
Часы и места API отдаёт только за последний полный день: пропущенный день не восстановить.
Дней и часов без ставок в таблицах нет.

Таблицы ReplacingMergeTree(_loaded_at), после загрузки OPTIMIZE FINAL: одна строка на ключ.
Креды: Variable CH_DBT_PASSWORD (CH-юзер dbt).
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task

API_URL = "https://studio.engine.io/api/insights"
TEAM = "kikirika"
CH_URL = "http://clickhouse:8123/"
CH_DB = "raw"
PREFIX = "engine_insights_"
RANK_RANGES = ("1d", "7d", "30d")

COMMON = "_loaded_at DateTime64(3, 'UTC') DEFAULT now64(3)"
TABLES = {
    "games": (
        "team String, game String, name String, released Nullable(Date), rtp Nullable(Float64), "
        "max_win Nullable(Float64), standard_deviation Nullable(Float64)",
        "(team, game)", "Engine Insights: справочник живых игр студии"),
    "game_daily": (
        "day Date, team String, game String, turnover_usd Decimal(18, 6), bets UInt64, players UInt64",
        "(team, game, day)", "Engine Insights: игра × день (UTC, USD)"),
    "studio_daily": (
        "day Date, team String, turnover_usd Decimal(18, 6), bets UInt64, players UInt64",
        "(team, day)", "Engine Insights: студия × день (UTC, USD), игроки уникальные по студии"),
    "game_hourly": (
        "hour DateTime('UTC'), team String, game String, turnover_usd Decimal(18, 6), bets UInt64",
        "(team, game, hour)", "Engine Insights: игра × час (UTC, USD целые), только с начала загрузки"),
    "ranks": (
        "day Date, team String, game String, period LowCardinality(String), category LowCardinality(String), "
        "rank UInt32, ranked_total UInt32",
        "(team, game, period, category, day)",
        "Engine Insights: места на конец дня day за период; game пустой = место студии"),
}


def _ddl(table: str) -> str:
    cols, key, comment = TABLES[table]
    return (f"CREATE TABLE IF NOT EXISTS {CH_DB}.{PREFIX}{table} ({cols}, {COMMON}) "
            f"ENGINE = ReplacingMergeTree(_loaded_at) ORDER BY {key} "
            f"COMMENT '{comment}. DAG rizottoaria__engine_insights'")


def _get(path: str, rng: str) -> dict:
    import time

    import requests

    for attempt in range(1, 6):
        r = requests.get(f"{API_URL}/{path}", params={"range": rng}, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(min(int(r.headers.get("Retry-After", 2 ** attempt)), 120))
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"Engine Insights {path}: превышено число повторов")


def _days(payload: dict) -> list[str]:
    start = datetime.strptime(payload["from"], "%Y-%m-%d")
    n = (datetime.strptime(payload["to"], "%Y-%m-%d") - start).days
    return [f"{start + timedelta(days=i):%Y-%m-%d}" for i in range(n)]


def _rank_rows(payload: dict, period: str, game: str) -> list[dict]:
    # rank 0 = в этом периоде места нет (не было ставок)
    return [{"day": _days(payload)[-1], "team": TEAM, "game": game, "period": period,
             "category": r["category"], "rank": r["rank"], "ranked_total": r["of"]}
            for r in payload["ranks"] if r["rank"]]


def collect(yesterday: str) -> dict[str, list[dict]]:
    """Забирает всё из API. Падает, если вчерашний день там ещё не закрыт."""
    rows = {t: [] for t in TABLES}

    studio = _get(f"publishers/{TEAM}", "90d")
    days = _days(studio)
    if days[-1] != yesterday:
        raise RuntimeError(f"API отдаёт данные по {days[-1]}, ожидался {yesterday}")
    if not studio["games"]:
        raise RuntimeError("API не вернул ни одной игры студии")
    rows["studio_daily"] = [{"day": s["date"], "team": TEAM, "turnover_usd": s["turnoverUsd"],
                             "bets": s["bets"], "players": s["players"]} for s in studio["series"]]
    for period in RANK_RANGES:
        rows["ranks"] += _rank_rows(_get(f"publishers/{TEAM}", period), period, "")

    for entry in studio["games"]:
        slug = entry["game"]["slug"]
        path = f"games/{TEAM}/{slug}"
        full = _get(path, "90d")
        facts = full["facts"] or {}
        rows["games"].append({
            "team": TEAM, "game": slug, "name": entry["game"]["name"], "released": facts.get("released"),
            "rtp": facts.get("rtp"), "max_win": facts.get("maxWin"),
            "standard_deviation": facts.get("standardDeviation")})
        # в series оборот округлён до доллара, в trend по студии он с центами
        exact = dict(zip(days, entry["trend"])) if len(entry["trend"]) == len(days) else {}
        for s in full["series"]:
            cents = exact.get(s["date"])
            if cents is None or abs(cents - s["turnoverUsd"]) > 1:
                cents = s["turnoverUsd"]
            rows["game_daily"].append({
                "day": s["date"], "team": TEAM, "game": slug, "turnover_usd": round(cents, 6),
                "bets": s["bets"], "players": s["players"]})
        for period in RANK_RANGES:
            payload = _get(path, period)
            rows["ranks"] += _rank_rows(payload, period, slug)
            if period == "1d":
                rows["game_hourly"] += [{
                    "hour": s["date"], "team": TEAM, "game": slug,
                    "turnover_usd": s["turnoverUsd"], "bets": s["bets"]} for s in payload["series"]]
    return rows


def load(rows: dict[str, list[dict]], password: str) -> None:
    import json

    import requests

    def ch(query, data=None):
        r = requests.post(CH_URL, params={"query": query, "date_time_input_format": "best_effort"},
                          data=data, auth=("dbt", password), timeout=120)
        if r.status_code != 200:
            raise RuntimeError(f"CH error {r.status_code}: {r.text[:500]}")

    for table, items in rows.items():
        ch(_ddl(table))
        if items:
            body = "\n".join(json.dumps(i, ensure_ascii=False) for i in items).encode("utf-8")
            ch(f"INSERT INTO {CH_DB}.{PREFIX}{table} FORMAT JSONEachRow", body)
            ch(f"OPTIMIZE TABLE {CH_DB}.{PREFIX}{table} FINAL")
        print(f"{table}: {len(items)} строк")


@dag(
    dag_id="rizottoaria__engine_insights",
    schedule="30 3 * * *",
    start_date=datetime(2026, 12, 24),
    catchup=False,
    max_active_runs=1,
    tags=["engine", "slots", "clickhouse"],
    default_args={"retries": 5, "retry_delay": timedelta(minutes=30)},
    doc_md=__doc__,
)
def engine_insights():

    @task(execution_timeout=timedelta(minutes=20))
    def load_insights() -> None:
        from datetime import timezone

        from airflow.sdk import Variable

        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
        load(collect(yesterday), Variable.get("CH_DBT_PASSWORD"))

    load_insights()


engine_insights()
