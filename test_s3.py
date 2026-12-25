import requests
import pandas as pd
from datetime import datetime, timezone, timedelta
from airflow.sdk import dag, task
from airflow.models import Variable

BASE              = "EUR"
TG_CHAT_ID        = "219022108"



def on_failure_callback(context):
    tg_token   = Variable.get("tg_bot_token")
    tg_chat_id = TG_CHAT_ID
    dag_id  = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    exc     = context.get("exception", "unknown error")
    msg = (
        "Airflow DAG failed\n"
        "DAG: " + dag_id + "\n"
        "Task: " + task_id + "\n"
        "Error: " + str(exc)[:200]
    )
    requests.post(
        "https://api.telegram.org/bot" + tg_token + "/sendMessage",
        json={"chat_id": tg_chat_id, "text": msg},
        timeout=10,
    )

default_args = {
    "owner": "rizottoaria",
    "on_failure_callback": on_failure_callback,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="currency_rates_etl",
    start_date=datetime(2026, 5, 15),
    schedule="0 5 * * *",
    catchup=False,
    default_args=default_args,
    tags=["currency"],
    on_failure_callback=on_failure_callback,
)
def currency_rates_etl():

    @task
    def fetch_rates() -> dict:
        api_key = Variable.get("exchangerate_key")
        url = "https://v6.exchangerate-api.com/v6/" + api_key + "/latest/" + BASE
        response = requests.get(url, timeout=15)
        response.raise_for_status()
        return response.json()

    @task
    def ingest_to_clickhouse(data: dict) -> int:
        # Sink в CH на 185 (petbuddy.currency_rates, ReplacingMergeTree(update_at)).
        # Нужен dbt-моделям int_currency_rates_usd / int_iap_usd. HTTP-паттерн как в ben_user_raw.
        import json
        auth    = ("dbt", Variable.get("CH_DBT_PASSWORD"))
        ch_host = Variable.get("CH_DBT_HOST")
        ch_url  = "http://" + ch_host + ":8123/"

        base          = data["base_code"]
        business_date = pd.to_datetime(data["time_last_update_utc"]).date().isoformat()
        update_at     = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

        lines = [json.dumps({
            "business_date": business_date, "base_currency": base,
            "target_currency": t, "rate": float(r), "update_at": update_at,
        }) for t, r in data["conversion_rates"].items()]

        q = ("INSERT INTO petbuddy.currency_rates "
             "(business_date, base_currency, target_currency, rate, update_at) FORMAT JSONEachRow")
        resp = requests.post(ch_url, params={"query": q},
                             data="\n".join(lines).encode("utf-8"), auth=auth, timeout=60)
        resp.raise_for_status()
        print("CH currency_rates: " + str(len(lines)) + " строк за " + business_date)
        return len(lines)

    rates = fetch_rates()
    ingest_to_clickhouse(rates)


currency_rates_etl()