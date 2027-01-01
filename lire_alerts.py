"""
Алерты в Telegram для DAG'ов lire (ANUTINA). Не DAG, а общий модуль.

- tg_send(text)          — отправить сообщение боту lire.
- on_task_failure(ctx)   — on_failure_callback: задача упала после всех повторов.

Variables:
- LIRE_TG_BOT_TOKEN — токен бота.
- LIRE_TG_CHAT_ID   — куда слать (один id или несколько через запятую). Если не задан, сообщения
                      уходят во все чаты, которые писали боту (getUpdates), и первый найденный id
                      сохраняется в Variable.
"""
from __future__ import annotations

import html


def _var(name: str):
    """Variable из задачи (airflow.sdk) или, вне задачи, напрямую из базы метаданных."""
    try:
        from airflow.sdk import Variable

        v = Variable.get(name, default=None)
        if v is not None:
            return v
    except Exception:
        pass
    try:
        from airflow.models import Variable

        return Variable.get(name, default_var=None)
    except Exception:
        return None


def _chat_ids(token: str) -> list[str]:
    import requests

    ids = _var("LIRE_TG_CHAT_ID")
    if ids:
        return [x.strip() for x in str(ids).split(",") if x.strip()]
    r = requests.get(f"https://api.telegram.org/bot{token}/getUpdates", timeout=15).json()
    found: list[str] = []
    for u in r.get("result", []):
        for key in ("message", "my_chat_member", "channel_post"):
            chat = (u.get(key) or {}).get("chat")
            if chat and str(chat["id"]) not in found:
                found.append(str(chat["id"]))
    if found:
        try:
            from airflow.models import Variable

            Variable.set("LIRE_TG_CHAT_ID", ",".join(found))
        except Exception as e:  # noqa: BLE001
            print("не удалось сохранить LIRE_TG_CHAT_ID:", e)
    return found


def tg_send(text: str) -> bool:
    import requests

    token = _var("LIRE_TG_BOT_TOKEN")
    if not token:
        print("LIRE_TG_BOT_TOKEN не задан, алерт не отправлен:\n", text)
        return False
    chats = _chat_ids(token)
    if not chats:
        print("Боту lire никто не писал, алерт не отправлен:\n", text)
        return False
    ok = False
    for chat in chats:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data={"chat_id": chat, "text": text[:4000], "parse_mode": "HTML", "disable_web_page_preview": "true"},
            timeout=15,
        )
        ok = ok or r.ok
        if not r.ok:
            print("telegram:", r.status_code, r.text[:300])
    return ok


DEDUP_HOURS = 6


def _set_var(name: str, value: str) -> None:
    try:
        from airflow.sdk import Variable

        Variable.set(name, value)
        return
    except Exception:
        pass
    try:
        from airflow.models import Variable

        Variable.set(name, value)
    except Exception as e:  # noqa: BLE001
        print(f"не удалось сохранить {name}:", e)


def _seen_recently(key: str) -> bool:
    """Та же ошибка того же DAG'а за последние DEDUP_HOURS часов уже отправлялась (ежечасные DAG'и не спамят)."""
    import json
    import time

    try:
        seen = json.loads(_var("LIRE_TG_DEDUP") or "{}")
    except ValueError:
        seen = {}
    now = time.time()
    seen = {k: t for k, t in seen.items() if now - t < DEDUP_HOURS * 3600}
    if key in seen:
        return True
    seen[key] = now
    _set_var("LIRE_TG_DEDUP", json.dumps(seen, ensure_ascii=False))
    return False


def on_task_failure(context) -> None:
    try:
        ti = context.get("ti") or context.get("task_instance")
        dag_id = getattr(ti, "dag_id", "?")
        task_id = getattr(ti, "task_id", "?")
        try_n = getattr(ti, "try_number", "")
        run = context.get("dag_run")
        run_id = getattr(run, "run_id", "")
        err = context.get("exception")
        err_text = f"{type(err).__name__}: {err}" if err else "нет текста ошибки"
        import re

        if _seen_recently(f"{dag_id}|{task_id}|" + re.sub(r"[0-9]+", "#", err_text)[:200]):
            print("такая же ошибка уже отправлялась, алерт пропущен")
            return
        text = (
            f"❌ <b>lire: ошибка обновления базы</b>\n"
            f"DAG: <code>{html.escape(dag_id)}</code>\n"
            f"Задача: <code>{html.escape(task_id)}</code> (попытка {try_n})\n"
            f"Запуск: {html.escape(str(run_id))}\n\n"
            f"<pre>{html.escape(err_text[:2500])}</pre>"
        )
        tg_send(text)
    except Exception as e:  # noqa: BLE001
        print("on_task_failure: алерт не отправлен:", e)
