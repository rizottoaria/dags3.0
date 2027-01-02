"""
rizottoaria__lire_marts

Витрины для дашбордов ANUTINA поверх сырых таблиц базы lire (ClickHouse на 185). Запуск раз в день
в 04:00 UTC, после выгрузок МоегоСклада, WB, Ozon, Маркета и Google Таблиц (те стартуют в 00:00 UTC).
Каждый прогон пересоздаёт вьюхи и полностью пересобирает таблицы mart_* (CREATE OR REPLACE TABLE).

Вьюхи (логика):
- lire.v_sku          — баркод → товар МоегоСклада, вид (набор / одиночная пара / прочее) и себестоимость единицы.
                        Себестоимость: лист «Себест» → «ВЭД реестр» (Себест ед.) → средневзвешенная по остаткам
                        МоегоСклада на последний снимок → закупочная цена карточки. cost_source — откуда взята.
                        МойСклад не первый: у готовых наборов его себестоимость почти нулевая (наборы собираются
                        из одиночных пар без себестоимости).
- lire.v_mp_barcode   — sku Ozon / offer_id Маркета → баркод (предпочитается баркод, который есть в МоёмСкладе).
- lire.v_gs_ved_all   — «ВЭД реестр» по всем дневным срезам (для истории товара в пути).
- lire.v_fact_daily   — день × канал × баркод: продажи, деньги, удержания площадок, остатки и товар в пути.
- lire.v_dq_issues    — ошибки и несостыковки в источниках (одна строка = одна проблема).

Таблицы (их читает Superset):
- lire.mart_fact_daily, lire.mart_sku, lire.mart_dq_issues.

Правила в mart_fact_daily:
- Деньги в рублях. Расходы площадок положительные (commission_rub, logistics_rub, storage_rub, ads_rub,
  other_fees_rub). Валовая маржа = выручка − комиссия − логистика − хранение − прочие удержания − себестоимость
  проданного; реклама в маржу не входит (отдельно ads_rub).
- WB: отчёт о реализации (дата операции rr_date), выручка = retail_amount, к перечислению = for_pay, комиссия =
  выручка − for_pay. Возвраты уменьшают выручку и штуки.
- Ozon: выручка, комиссия и выплата — из отправлений FBO/FBS со статусом delivered (дата = in_process_at);
  логистика, хранение, реклама, эквайринг и прочее — из начислений (части комиссии из начислений не берутся:
  commission и sale_commission там дублируются).
- Маркет: заказы DELIVERED по дате создания, выручка = buyer_total + marketplace_total, комиссия заказа
  распределена по строкам пропорционально сумме; RETURNED — возвраты в штуках.
- Остатки (row_type = 'остаток'): свои склады МоегоСклада + остатки на складах площадок из их API + товар в пути
  (к клиенту / от клиента / в заявленных поставках) + «ВЭД реестр» со статусом «В пути».
  Склады МоегоСклада из папки «Транзитные» (ОЗОН, Вайлдберриз, Маркет Яндекс) в запас не входят — это зеркало
  складов площадок, их количество лежит в ms_mirror_qty для сверки. «Размещен» и «Производится» из ВЭД —
  в ordered_qty (заказано у производителя), в запас для GMROI не входят.
- stock_cost_rub/transit_cost_rub = количество × себестоимость SKU (если её нет — себестоимость отчёта МоегоСклада).
- Себестоимость проданного = (продано − возвраты) × текущая себестоимость SKU (истории себестоимости пока нет).

Креды: Variable CH_DBT_PASSWORD.
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from lire_alerts import on_task_failure

CH_URL = "http://clickhouse:8123/"
DB = "lire"

# WB отдаёт часть баркодов в 14-значном виде с ведущим нулём (04660520870017), а в МоёмСкладе у карточки
# записан 13-значный (4660520870017). Если баркода нет в МоёмСкладе, а без нуля он есть, берём без нуля.
WB_BC = ("if(length(barcode) = 14 AND startsWith(barcode, '0') AND NOT has(msb, barcode) "
         "AND has(msb, substring(barcode, 2)), substring(barcode, 2), barcode)")

STATEMENTS = [
    # ---------------------------------------------------------------- SKU
    f"""CREATE OR REPLACE VIEW {DB}.v_sku AS
WITH bc AS (
    SELECT barcode, argMin(id, archived) AS ms_id, uniqExact(id) AS ms_n
    FROM (SELECT id, archived,
                 arrayJoin(arrayDistinct(arrayFilter(x -> x != '', arrayConcat(barcodes, [code])))) AS barcode
          FROM {DB}.ms_assortment)
    GROUP BY barcode),
sc AS (
    SELECT assortment_id AS ms_id,
           sumIf(stock * cost_price_rub, stock > 0 AND cost_price_rub > 0)
             / nullIf(sumIf(stock, stock > 0 AND cost_price_rub > 0), 0) AS cost
    FROM {DB}.ms_stock_daily
    WHERE snapshot_at = (SELECT max(snapshot_at) FROM {DB}.ms_stock_daily)
    GROUP BY assortment_id),
gs AS (
    SELECT barcode, argMax(cost_rub, row_num) AS cost
    FROM {DB}.v_gs_cost WHERE cost_rub > 0 AND barcode != '' GROUP BY barcode),
ved AS (
    SELECT barcode, argMax(cost_unit_rub, row_num) AS cost
    FROM {DB}.v_gs_ved_registry WHERE cost_unit_rub > 0 AND barcode != '' GROUP BY barcode)
SELECT b.barcode AS barcode, b.ms_id AS ms_id, b.ms_n AS ms_n,
       a.name AS ms_name, a.article AS ms_article, a.path_name AS ms_folder, a.archived AS ms_archived,
       multiIf(a.name ILIKE '%готов%', 'набор', a.name ILIKE '%фасов%', 'одиночная пара', 'прочее') AS kind,
       sc.cost AS cost_ms_rub, gs.cost AS cost_sheet_rub, ved.cost AS cost_ved_rub,
       nullIf(a.buy_price_rub, 0) AS buy_price_rub,
       coalesce(gs.cost, ved.cost, sc.cost, nullIf(a.buy_price_rub, 0)) AS cost_rub,
       multiIf(gs.cost > 0, 'Себест', ved.cost > 0, 'ВЭД реестр', sc.cost > 0, 'МойСклад',
               a.buy_price_rub > 0, 'закупочная цена', 'нет') AS cost_source
FROM bc AS b
LEFT JOIN {DB}.ms_assortment AS a ON a.id = b.ms_id
LEFT JOIN sc ON sc.ms_id = b.ms_id
LEFT JOIN gs ON gs.barcode = b.barcode
LEFT JOIN ved ON ved.barcode = b.barcode
SETTINGS join_use_nulls = 1""",

    # ---------------------------------------------------------------- id площадки → баркод
    f"""CREATE OR REPLACE VIEW {DB}.v_mp_barcode AS
WITH (SELECT groupUniqArray(barcode) FROM {DB}.v_sku) AS msb
SELECT 'Ozon' AS channel, cabinet, toString(sku) AS mp_key, offer_id, name AS mp_name,
       if(arrayFirst(x -> has(msb, x), barcodes) != '', arrayFirst(x -> has(msb, x), barcodes), barcodes[1])
         AS barcode
FROM {DB}.oz_products
ARRAY JOIN arrayDistinct(arrayFilter(x -> x > 0, [sku_fbo, sku_fbs])) AS sku
UNION ALL
SELECT 'Яндекс Маркет', cabinet, offer_id, offer_id, name,
       if(arrayFirst(x -> has(msb, x), barcodes) != '', arrayFirst(x -> has(msb, x), barcodes), barcodes[1])
FROM {DB}.ym_offers""",

    # ---------------------------------------------------------------- ВЭД реестр по всем срезам
    f"""CREATE OR REPLACE VIEW {DB}.v_gs_ved_all AS
SELECT toDate(snapshot_at) AS date, row_num, data['Партия'] AS party, data['ID'] AS item_id,
       data['Артикул'] AS article, data['Баркод'] AS barcode, data['Статус'] AS status,
       toFloat64OrNull(replaceAll(data['Себест ед.'], ',', '.')) AS cost_unit_rub,
       toFloat64OrNull(replaceAll(data['Зак. Total'], ',', '.')) AS order_total,
       toFloat64OrNull(replaceAll(data['Кол-во факт Total'], ',', '.')) AS fact_total
FROM {DB}.gs_rows
WHERE book = 'plan_fact' AND sheet = 'ВЭД реестр' AND (data['Артикул'] != '' OR data['ID'] != '')""",

    # ---------------------------------------------------------------- дневной факт
    f"""CREATE OR REPLACE VIEW {DB}.v_fact_daily AS
WITH (SELECT groupUniqArray(barcode) FROM {DB}.v_sku) AS msb,
oz_cls AS (
    SELECT toString(id) AS component,
           multiIf(name IN ('Acquiring', 'CorrectionCommission'), 'commission',
                   match(name, '(?i)promot|payperclick|review|mailing'), 'ads',
                   match(name, '(?i)placement|storage'), 'storage',
                   match(name, '(?i)logist|lastmile|courier|deliver|crossdock|return|pickup|supply|pack|dropoff|transit'),
                     'logistics',
                   'other') AS cls
    FROM {DB}.oz_accrual_types),
ozm AS (SELECT cabinet, mp_key, any(barcode) AS barcode FROM {DB}.v_mp_barcode WHERE channel = 'Ozon'
        GROUP BY cabinet, mp_key),
ymm AS (SELECT cabinet, mp_key, any(barcode) AS barcode FROM {DB}.v_mp_barcode WHERE channel = 'Яндекс Маркет'
        GROUP BY cabinet, mp_key),
f AS (
    -- WB: отчёт о реализации
    SELECT assumeNotNull(rr_date) AS date, 'WB' AS channel, toString(cabinet) AS cabinet, '' AS location,
           barcode, any(vendor_code) AS mp_name, 'продажи' AS row_type,
           sumIf(quantity, doc_type_name = 'Продажа') AS sold_qty,
           sumIf(quantity, doc_type_name = 'Возврат') AS returned_qty,
           sumIf(retail_amount, doc_type_name = 'Продажа') - sumIf(retail_amount, doc_type_name = 'Возврат')
             AS revenue_rub,
           sumIf(for_pay, doc_type_name = 'Продажа') - sumIf(for_pay, doc_type_name = 'Возврат') AS payout_rub,
           revenue_rub - payout_rub AS commission_rub,
           sum(delivery_service + rebill_logistic_cost) AS logistics_rub,
           sum(paid_storage) AS storage_rub, toFloat64(0) AS ads_rub,
           sum(penalty + deduction + paid_acceptance - additional_payment) AS other_fees_rub,
           toFloat64(0) AS stock_qty, toFloat64(0) AS transit_qty, toFloat64(0) AS ordered_qty,
           toFloat64(0) AS ms_mirror_qty, toFloat64(0) AS own_cost_rub
    FROM (SELECT * REPLACE ({WB_BC} AS barcode) FROM {DB}.wb_realization FINAL)
    WHERE rr_date IS NOT NULL
    GROUP BY date, cabinet, barcode

    UNION ALL
    -- Ozon: доставленные отправления
    SELECT toDate(p.in_process_at), 'Ozon', toString(p.cabinet), '', ifNull(m.barcode, ''), any(p.offer_id),
           'продажи', sum(p.quantity), 0, sum(p.price * p.quantity), sum(p.payout), -sum(p.commission_amount),
           0, 0, 0, 0, 0, 0, 0, 0, 0
    FROM {DB}.oz_postings AS p FINAL
    LEFT JOIN ozm AS m ON m.cabinet = p.cabinet AND m.mp_key = toString(p.sku)
    WHERE p.status = 'delivered'
    GROUP BY toDate(p.in_process_at), p.cabinet, ifNull(m.barcode, '')

    UNION ALL
    -- Ozon: удержания из начислений
    SELECT a.date, 'Ozon', toString(a.cabinet), '', ifNull(m.barcode, ''), '', 'расходы', 0, 0, 0, 0,
           -sumIf(a.amount, c.cls = 'commission'), -sumIf(a.amount, c.cls = 'logistics'),
           -sumIf(a.amount, c.cls = 'storage'), -sumIf(a.amount, c.cls = 'ads'),
           -sumIf(a.amount, c.cls NOT IN ('commission', 'logistics', 'storage', 'ads')),
           0, 0, 0, 0, 0
    FROM {DB}.oz_accruals AS a
    LEFT JOIN oz_cls AS c ON c.component = a.component
    LEFT JOIN ozm AS m ON m.cabinet = a.cabinet AND m.mp_key = toString(a.sku)
    WHERE a.component NOT IN ('sale_amount', 'commission', 'sale_commission', 'bonus', 'coinvestment')
    GROUP BY a.date, a.cabinet, ifNull(m.barcode, '')

    UNION ALL
    -- Маркет: заказы
    SELECT o.creation_date, 'Яндекс Маркет', toString(o.cabinet), '', ifNull(m.barcode, ''), any(o.offer_id),
           'продажи', sumIf(o.count, o.status = 'DELIVERED'), sumIf(o.count, o.status = 'RETURNED'),
           sumIf(o.line_total, o.status = 'DELIVERED'),
           sumIf(o.line_total - o.line_comm, o.status = 'DELIVERED'), sumIf(o.line_comm, o.status = 'DELIVERED'),
           0, 0, 0, 0, 0, 0, 0, 0, 0
    FROM (SELECT cabinet, order_id, creation_date, status, offer_id, count,
                 buyer_total + marketplace_total AS line_total,
                 ifNull(sum(order_commissions) OVER w * (buyer_total + marketplace_total)
                   / nullIf(sum(buyer_total + marketplace_total) OVER w, 0), 0) AS line_comm
          FROM {DB}.ym_orders FINAL
          WINDOW w AS (PARTITION BY cabinet, campaign_id, order_id)) AS o
    LEFT JOIN ymm AS m ON m.cabinet = o.cabinet AND m.mp_key = o.offer_id
    WHERE o.status IN ('DELIVERED', 'RETURNED')
    GROUP BY o.creation_date, o.cabinet, ifNull(m.barcode, '')

    UNION ALL
    -- МойСклад: остатки по складам
    SELECT toDate(d.snapshot_at), 'МойСклад', '', s.name, d.code, any(d.name), 'остаток',
           0, 0, 0, 0, 0, 0, 0, 0, 0,
           sumIf(d.stock, NOT mirror), 0, 0, sumIf(d.stock, mirror),
           sumIf(d.stock * d.cost_price_rub, d.cost_price_rub > 0) / nullIf(sumIf(d.stock, d.cost_price_rub > 0), 0)
    FROM {DB}.ms_stock_daily AS d
    JOIN (SELECT id, name, name = 'Транзитные' OR path_name LIKE 'Транзитные%' AS mirror FROM {DB}.ms_store) AS s
      ON s.id = d.store_id
    GROUP BY toDate(d.snapshot_at), s.name, d.code

    UNION ALL
    -- WB: остатки на складах и в пути к/от клиента
    SELECT toDate(snapshot_at), 'WB', toString(cabinet), warehouse_name, barcode, any(vendor_code), 'остаток',
           0, 0, 0, 0, 0, 0, 0, 0, 0,
           sumIf(quantity, warehouse_kind = 'warehouse'), sumIf(quantity, warehouse_kind IN ('to_client', 'from_client')),
           0, 0, 0
    FROM (SELECT * REPLACE ({WB_BC} AS barcode) FROM {DB}.wb_stock_daily)
    WHERE warehouse_kind != 'total'
    GROUP BY toDate(snapshot_at), cabinet, warehouse_name, barcode

    UNION ALL
    -- Ozon: остатки
    SELECT toDate(o.snapshot_at), 'Ozon', toString(o.cabinet), o.warehouse_name, ifNull(m.barcode, ''),
           any(o.offer_id), 'остаток', 0, 0, 0, 0, 0, 0, 0, 0, 0,
           sum(o.available_stock_count),
           sum(o.requested_stock_count + o.transit_stock_count + o.outbound_pending_delivery
               + o.return_from_customer_stock_count),
           0, 0, 0
    FROM {DB}.oz_stock_daily AS o
    LEFT JOIN ozm AS m ON m.cabinet = o.cabinet AND m.mp_key = toString(o.sku)
    GROUP BY toDate(o.snapshot_at), o.cabinet, o.warehouse_name, ifNull(m.barcode, '')

    UNION ALL
    -- Маркет: годный остаток
    SELECT toDate(y.snapshot_at), 'Яндекс Маркет', toString(y.cabinet), toString(y.warehouse_id),
           ifNull(m.barcode, ''), any(y.offer_id), 'остаток', 0, 0, 0, 0, 0, 0, 0, 0, 0,
           sumIf(y.count, y.stock_type = 'FIT'), 0, 0, 0, 0
    FROM {DB}.ym_stock_daily AS y
    LEFT JOIN ymm AS m ON m.cabinet = y.cabinet AND m.mp_key = y.offer_id
    GROUP BY toDate(y.snapshot_at), y.cabinet, y.warehouse_id, ifNull(m.barcode, '')

    UNION ALL
    -- Производство (ВЭД реестр): в пути и заказано
    SELECT date, 'Производство (ВЭД)', '', status, barcode, any(article), 'остаток', 0, 0, 0, 0, 0, 0, 0, 0, 0,
           0,
           sumIf(greatest(ifNull(order_total, 0) - ifNull(fact_total, 0), 0), status = 'В пути'),
           sumIf(greatest(ifNull(order_total, 0) - ifNull(fact_total, 0), 0), status IN ('Размещен', 'Производится')),
           0,
           sumIf(cost_unit_rub * ifNull(order_total, 0), cost_unit_rub > 0) / nullIf(sumIf(ifNull(order_total, 0), cost_unit_rub > 0), 0)
    FROM {DB}.v_gs_ved_all
    WHERE status IN ('В пути', 'Размещен', 'Производится')
    GROUP BY date, status, barcode
)
SELECT assumeNotNull(f.date) AS date, f.channel AS channel, f.cabinet AS cabinet, f.location AS location, f.row_type AS row_type,
       f.barcode AS barcode, ifNull(s.ms_name, '') AS ms_name, ifNull(s.ms_article, '') AS ms_article,
       ifNull(if(s.ms_name IS NULL OR s.ms_name = '', f.mp_name, s.ms_name), '') AS product,
       ifNull(s.kind, 'нет в МоёмСкладе') AS kind, s.barcode IS NOT NULL AS in_ms,
       s.cost_rub AS cost_rub, ifNull(s.cost_source, 'нет') AS cost_source,
       f.sold_qty AS sold_qty, f.returned_qty AS returned_qty, f.sold_qty - f.returned_qty AS net_qty,
       f.revenue_rub AS revenue_rub, f.payout_rub AS payout_rub, f.commission_rub AS commission_rub,
       f.logistics_rub AS logistics_rub, f.storage_rub AS storage_rub, f.ads_rub AS ads_rub,
       f.other_fees_rub AS other_fees_rub,
       f.commission_rub + f.logistics_rub + f.storage_rub + f.other_fees_rub AS mp_fees_rub,
       (f.sold_qty - f.returned_qty) * ifNull(s.cost_rub, 0) AS cogs_rub,
       f.revenue_rub - (f.commission_rub + f.logistics_rub + f.storage_rub + f.other_fees_rub)
         - (f.sold_qty - f.returned_qty) * ifNull(s.cost_rub, 0) AS gross_margin_rub,
       f.stock_qty AS stock_qty, f.transit_qty AS transit_qty, f.ordered_qty AS ordered_qty,
       f.ms_mirror_qty AS ms_mirror_qty,
       f.stock_qty * coalesce(s.cost_rub, nullIf(f.own_cost_rub, 0), 0) AS stock_cost_rub,
       f.transit_qty * coalesce(s.cost_rub, nullIf(f.own_cost_rub, 0), 0) AS transit_cost_rub,
       f.ordered_qty * coalesce(s.cost_rub, nullIf(f.own_cost_rub, 0), 0) AS ordered_cost_rub,
       (f.stock_qty + f.transit_qty) * coalesce(s.cost_rub, nullIf(f.own_cost_rub, 0), 0) AS inventory_cost_rub
FROM f
LEFT JOIN {DB}.v_sku AS s ON s.barcode = f.barcode AND f.barcode != ''
SETTINGS join_use_nulls = 1""",

    f"CREATE OR REPLACE TABLE {DB}.mart_sku ENGINE = MergeTree ORDER BY barcode "
    f"COMMENT 'SKU МоегоСклада с себестоимостью. DAG rizottoaria__lire_marts' AS SELECT * FROM {DB}.v_sku",

    f"CREATE OR REPLACE TABLE {DB}.mart_fact_daily ENGINE = MergeTree ORDER BY (date, channel, barcode) "
    f"COMMENT 'Продажи, удержания, остатки по дням и каналам. DAG rizottoaria__lire_marts' "
    f"AS SELECT * FROM {DB}.v_fact_daily",

    # ---------------------------------------------------------------- ошибки
    f"""CREATE OR REPLACE VIEW {DB}.v_dq_issues AS
WITH (SELECT groupUniqArray(barcode) FROM {DB}.mart_sku) AS msb,
     (SELECT max(snapshot_at) FROM {DB}.gs_rows) AS gs_last,
     (SELECT max(date) FROM {DB}.mart_fact_daily WHERE row_type = 'остаток' AND channel = 'МойСклад') AS st_last,
     today() - 90 AS d90,
     last_st AS (SELECT channel, max(date) AS d FROM {DB}.mart_fact_daily WHERE row_type = 'остаток'
                 GROUP BY channel)
SELECT * FROM (
    -- товары площадок без пары в МоёмСкладе
    SELECT c.channel AS source, 'Баркод площадки не найден в МоёмСкладе' AS check_name, 'ошибка' AS severity,
           c.barcode AS object_key, any(product) AS object_name,
           concat('продано за 90 дн.: ', toString(sum(net_qty)), ', остаток на последний день: ',
                  toString(sumIf(stock_qty, date = l.d))) AS details,
           sum(net_qty) AS value
    FROM {DB}.mart_fact_daily AS c
    LEFT JOIN last_st AS l ON l.channel = c.channel
    WHERE c.channel IN ('WB', 'Ozon', 'Яндекс Маркет') AND date >= d90 AND NOT in_ms AND barcode != ''
      AND (sold_qty > 0 OR stock_qty > 0)
    GROUP BY c.channel, c.barcode

    UNION ALL
    SELECT channel, 'Продажи без баркода (не сопоставлен товар площадки)', 'ошибка', '(нет баркода)', '',
           concat('строк: ', toString(count()), ', выручка: ', toString(round(sum(revenue_rub)))), sum(revenue_rub)
    FROM {DB}.mart_fact_daily
    WHERE channel IN ('WB', 'Ozon', 'Яндекс Маркет') AND date >= d90 AND barcode = '' AND sold_qty > 0
    GROUP BY channel

    UNION ALL
    SELECT 'МойСклад', 'Нет себестоимости у товара с продажами или остатком', 'ошибка', barcode, any(product),
           concat('каналы: ', arrayStringConcat(groupUniqArray(channel), ', '), '; продано за 90 дн.: ',
                  toString(sum(net_qty))),
           sum(net_qty)
    FROM {DB}.mart_fact_daily
    WHERE date >= d90 AND in_ms AND cost_rub IS NULL AND (sold_qty > 0 OR stock_qty > 0)
    GROUP BY barcode

    UNION ALL
    SELECT 'МойСклад', 'Себестоимость МоегоСклада и листа «Себест» расходится больше чем на 20 %', 'предупреждение',
           barcode, ms_name,
           concat('МойСклад ', toString(round(cost_ms_rub, 2)), ' ₽, «Себест» ', toString(round(cost_sheet_rub, 2)), ' ₽'),
           round(cost_sheet_rub - cost_ms_rub, 2)
    FROM {DB}.mart_sku
    WHERE cost_ms_rub > 0 AND cost_sheet_rub > 0 AND abs(cost_sheet_rub - cost_ms_rub) / cost_ms_rub > 0.2

    UNION ALL
    SELECT 'МойСклад', 'Один баркод у нескольких товаров', 'ошибка', barcode, ms_name,
           concat('товаров с этим баркодом: ', toString(ms_n)), toFloat64(ms_n)
    FROM {DB}.mart_sku WHERE ms_n > 1

    UNION ALL
    SELECT 'МойСклад', 'Отрицательный остаток', 'ошибка', concat(location, ' · ', barcode), product,
           concat('склад ', location, ': ', toString(stock_qty)), stock_qty
    FROM {DB}.mart_fact_daily
    WHERE channel = 'МойСклад' AND date = st_last AND stock_qty < 0

    UNION ALL
    -- зеркальные склады МоегоСклада против остатков площадки
    SELECT ch, 'Остаток на складе площадки в МоёмСкладе не совпадает с площадкой', 'предупреждение', barcode, any(prod),
           concat('МойСклад: ', toString(sum(ms)), ', площадка (склад + в пути): ', toString(sum(mp))),
           sum(ms) - sum(mp)
    FROM (
        SELECT multiIf(location = 'ОЗОН', 'Ozon', location IN ('Вайлдберриз', 'ВБ Екатеренбург'), 'WB',
                       location = 'Маркет Яндекс', 'Яндекс Маркет', '') AS ch,
               barcode, product AS prod, ms_mirror_qty AS ms, 0 AS mp
        FROM {DB}.mart_fact_daily WHERE channel = 'МойСклад' AND date = st_last AND ms_mirror_qty != 0
        UNION ALL
        SELECT channel, barcode, product, 0, stock_qty + transit_qty
        FROM {DB}.mart_fact_daily
        WHERE channel IN ('WB', 'Ozon', 'Яндекс Маркет') AND row_type = 'остаток' AND date = st_last)
    WHERE ch != '' AND barcode != ''
    GROUP BY ch, barcode
    HAVING abs(sum(ms) - sum(mp)) >= 20 AND abs(sum(ms) - sum(mp)) >= 0.3 * greatest(sum(ms), sum(mp))
       AND sum(mp) + sum(ms) > 0 AND ch IN (SELECT channel FROM last_st WHERE d = st_last)

    UNION ALL
    -- ВЭД реестр
    SELECT 'ВЭД реестр', check_name, severity, concat('строка ', toString(row_num)),
           concat(item_id, ' ', article, if(size_new != '', concat(' ', size_new), '')), details, value
    FROM (
        SELECT row_num, item_id, article, size_new, barcode,
               arrayJoin(arrayFilter(x -> x.1 != '', [
                 (if(barcode = '' AND status NOT IN ('ОТКАЗ', ''), 'Нет баркода', ''), 'ошибка', status, 0.),
                 (if(barcode != '' AND NOT has(msb, barcode), 'Баркод не найден в МоёмСкладе', ''), 'ошибка', barcode, 0.),
                 (if(abs(ifNull(order_total, 0) - ifNull(order_wb, 0) - ifNull(order_ozon, 0)) > 0.5,
                     'Зак. Total ≠ Зак. WB + Зак. OZON', ''), 'ошибка',
                  concat(toString(order_total), ' ≠ ', toString(ifNull(order_wb, 0)), ' + ', toString(ifNull(order_ozon, 0))),
                  ifNull(order_total, 0) - ifNull(order_wb, 0) - ifNull(order_ozon, 0)),
                 (if(abs(ifNull(fact_total, 0) - ifNull(fact_wb, 0) - ifNull(fact_ozon, 0)) > 0.5,
                     'Факт Total ≠ факт WB + факт OZON', ''), 'ошибка',
                  concat(toString(fact_total), ' ≠ ', toString(ifNull(fact_wb, 0)), ' + ', toString(ifNull(fact_ozon, 0))),
                  ifNull(fact_total, 0) - ifNull(fact_wb, 0) - ifNull(fact_ozon, 0)),
                 (if(status = 'Принят' AND ifNull(fact_total, 0) = 0, 'Статус «Принят», но факт прихода пустой', ''),
                  'ошибка', '', 0.),
                 (if(status = '', 'Не заполнен статус', ''), 'предупреждение', '', 0.),
                 (if(status NOT IN ('ОТКАЗ', '') AND ifNull(cost_unit_rub, 0) = 0, 'Не заполнена себестоимость ед.', ''),
                  'ошибка', status, 0.),
                 (if(ifNull(fact_total, 0) > 1.1 * ifNull(order_total, 0) AND ifNull(order_total, 0) > 0,
                     'Факт больше заказа более чем на 10 %', ''), 'предупреждение',
                  concat('заказ ', toString(order_total), ', факт ', toString(fact_total)), fact_total - order_total),
                 (if(status IN ('Принят', 'В пути') AND status_date IS NULL, 'Нет даты статуса', ''), 'предупреждение',
                  status, 0.),
                 (if(match(party, '^[0-9]+,[0-9]+$'), 'Номер партии с запятой (в других строках через точку)', ''),
                  'предупреждение', party, 0.)
               ])) AS t,
               t.1 AS check_name, t.2 AS severity, t.3 AS details, t.4 AS value
        FROM {DB}.v_gs_ved_registry)

    UNION ALL
    -- таблица поставок: листы отгрузок
    SELECT concat('Таблица поставок: ', sheet), check_name, severity, concat('строка ', toString(row_num)), obj, details, toFloat64(0)
    FROM (
        SELECT sheet, row_num,
               multiIf(sheet ILIKE 'Отгрузки Ozon%', concat(data['Артикул'], ' ', data['Наименование товара']),
                       sheet ILIKE 'Отгрузки WB%', concat(data['Артикул поставщика'], ' ', data['Размер'], ' ', data['Баркод']),
                       concat(data['Название на Яндексе'], ' ', data['Штрихкоды'])) AS obj,
               multiIf(sheet ILIKE 'Отгрузки Ozon%', data['В поставке (шт.)'], sheet ILIKE 'Отгрузки WB%',
                       data['Количество, шт.'], data['Заявлено, шт']) AS qty_raw,
               multiIf(sheet ILIKE 'Отгрузки WB%', data['Баркод'], sheet ILIKE 'Отгрузки ЯМ%', data['Штрихкоды'], '') AS bc,
               arrayJoin(arrayFilter(x -> x.1 != '', arrayConcat(
                 [(if(qty_raw = '', 'Не заполнено количество', ''), 'ошибка', ''),
                  (if(qty_raw != '' AND toFloat64OrNull(replaceAll(qty_raw, ',', '.')) IS NULL, 'Количество не число', ''),
                   'ошибка', qty_raw),
                  (if(bc != '' AND NOT has(msb, bc), 'Баркод не найден в МоёмСкладе', ''), 'ошибка', bc),
                  (if(toDate32OrNull(data['Дата прихода факт']) < toDate32OrNull(data['Дата перемещения']),
                      'Дата прихода раньше даты перемещения', ''), 'ошибка',
                   concat(data['Дата перемещения'], ' → ', data['Дата прихода факт']))],
                 arrayMap(k -> (if(data[k] != '' AND toDate32OrNull(data[k]) IS NULL,
                                   concat('Дата не распознана: ', k), ''), 'ошибка', data[k]),
                          ['Дата перемещения', 'Дата забора груза', 'Дата авизации', 'Дата прихода факт'])))) AS t,
               t.1 AS check_name, t.2 AS severity, t.3 AS details
        FROM {DB}.gs_rows
        WHERE snapshot_at = gs_last AND book = 'supplies'
          AND (sheet ILIKE 'Отгрузки Ozon%' OR sheet ILIKE 'Отгрузки WB%' OR sheet ILIKE 'Отгрузки ЯМ%')
          AND sheet NOT ILIKE '%себес%' AND sheet NOT ILIKE '%копия%')

    UNION ALL
    -- лист «Себест»
    SELECT 'Таблица поставок: Себест', 'Один баркод с разной себестоимостью', 'ошибка', barcode, any(wb_article),
           arrayStringConcat(arrayMap(x -> toString(x), groupUniqArray(cost_rub)), ' / '), toFloat64(uniqExact(cost_rub))
    FROM {DB}.v_gs_cost WHERE barcode != '' AND cost_rub > 0
    GROUP BY barcode HAVING uniqExact(cost_rub) > 1

    UNION ALL
    -- свежесть данных
    SELECT src, 'Данные не обновлялись больше суток', 'ошибка', src, '',
           concat('последняя дата: ', toString(d)), toFloat64(today() - d)
    FROM (
        SELECT 'МойСклад: остатки' AS src, toDate(max(snapshot_at)) AS d FROM {DB}.ms_stock_daily
        UNION ALL SELECT 'WB: остатки', toDate(max(snapshot_at)) FROM {DB}.wb_stock_daily
        UNION ALL SELECT 'WB: отчёт о реализации', max(date_to) + 7 FROM {DB}.wb_realization
        UNION ALL SELECT 'WB: продажи', toDate(max(last_change_date)) FROM {DB}.wb_sales
        UNION ALL SELECT 'Ozon: остатки', toDate(max(snapshot_at)) FROM {DB}.oz_stock_daily
        UNION ALL SELECT 'Ozon: отправления', toDate(max(in_process_at)) FROM {DB}.oz_postings
        UNION ALL SELECT 'Яндекс Маркет: остатки', toDate(max(snapshot_at)) FROM {DB}.ym_stock_daily
        UNION ALL SELECT 'Google Таблицы', toDate(max(snapshot_at)) FROM {DB}.gs_rows)
    WHERE d < today() - 1
)""",

    f"CREATE OR REPLACE TABLE {DB}.mart_dq_issues ENGINE = MergeTree ORDER BY (source, check_name) "
    f"COMMENT 'Ошибки и несостыковки в источниках. DAG rizottoaria__lire_marts' "
    f"""AS SELECT now() AS checked_at, i.* EXCEPT (bc, ved_art), i.bc AS barcode,
       coalesce(nullIf(trim(s.ms_article), ''), nullIf(v.ved_article, ''), nullIf(i.ved_art, ''), '(без артикула)') AS article,
       coalesce(nullIf(s.ms_name, ''), nullIf(trim(ifNull(i.object_name, '')), ''), i.object_key) AS product
    FROM (SELECT *,
                 if(match(object_key, '^[0-9]{{8,14}}$'), object_key,
                    extract(concat(object_key, ' ', ifNull(object_name, ''), ' ', ifNull(details, '')), '([0-9]{{12,14}})')) AS bc,
                 if(source = 'ВЭД реестр', replaceRegexpOne(ifNull(object_name, ''), '^[^ ]+-[0-9]+ +', ''), '') AS ved_art
          FROM {DB}.v_dq_issues) i
    LEFT JOIN {DB}.mart_sku s ON s.barcode = i.bc
    LEFT JOIN (SELECT barcode, any(article) AS ved_article FROM {DB}.v_gs_ved_registry
               WHERE barcode != '' AND article != '' GROUP BY barcode) v ON v.barcode = i.bc
    SETTINGS join_use_nulls = 1""",

    # ---------------------------------------------------------------- баркоды WB, которых нет в МоёмСкладе
    f"""CREATE OR REPLACE VIEW {DB}.v_wb_barcodes_for_ms AS
WITH info AS (
    SELECT barcode, anyIf(supplier_article, supplier_article != '') AS supplier_article,
           anyIf(tech_size, tech_size != '') AS tech_size, any(nm_id) AS nm_id, anyIf(subject, subject != '') AS subject
    FROM (SELECT barcode, supplier_article, tech_size, nm_id, subject FROM {DB}.wb_sales
          UNION ALL SELECT barcode, '', tech_size, nm_id, subject FROM {DB}.wb_stock_daily)
    WHERE barcode != '' GROUP BY barcode)
SELECT multiIf(match(lower(d.product), ' 3$'), 'Набор по 3', match(lower(d.product), ' 5$'), 'Набор по 5', 'Прочее')
         AS set_group,
       multiIf(set_group = 'Набор по 3', 'Создать карточку набора по 3 с этим баркодом',
               set_group = 'Набор по 5', 'Добавить баркод в карточку набора «… Готов» нужного размера',
               'Найти товар в МоёмСкладе и добавить баркод или пропустить') AS todo,
       i.supplier_article AS supplier_article, i.tech_size AS tech_size,
       if(length(d.barcode) = 14 AND startsWith(d.barcode, '0'), substring(d.barcode, 2), d.barcode) AS ms_barcode,
       d.barcode AS wb_barcode, toString(i.nm_id) AS nm_id, i.subject AS subject,
       toInt64(d.value) AS sold_90d,
       toInt64OrZero(extract(d.details, 'остаток на последний день: (-?[0-9]+)')) AS wb_stock,
       d.checked_at AS checked_at
FROM {DB}.mart_dq_issues AS d
LEFT JOIN info AS i ON i.barcode = d.barcode
WHERE d.source = 'WB' AND d.check_name = 'Баркод площадки не найден в МоёмСкладе'
SETTINGS join_use_nulls = 0""",
]


def build(password: str) -> None:
    import requests

    for sql in STATEMENTS:
        r = requests.post(CH_URL, params={"query": sql}, auth=("dbt", password), timeout=900)
        if r.status_code != 200:
            raise RuntimeError(f"CH error {r.status_code}: {r.text[:800]}\n--- {sql[:200]}")
        print("ok:", sql.split("\n")[0][:110])
    for t in ("mart_sku", "mart_fact_daily", "mart_dq_issues"):
        r = requests.post(CH_URL, params={"query": f"SELECT count() FROM {DB}.{t}"}, auth=("dbt", password), timeout=60)
        print(t, r.text.strip())


def alert_stale(password: str) -> None:
    """Источники, которые не обновлялись больше суток (выгрузка не прошла или DAG не запускался) → Telegram."""
    import html

    import requests

    from lire_alerts import tg_send

    r = requests.post(
        CH_URL,
        params={"query": f"SELECT source, details, value FROM {DB}.mart_dq_issues "
                         f"WHERE check_name = 'Данные не обновлялись больше суток' ORDER BY value DESC FORMAT TSV"},
        auth=("dbt", password), timeout=60,
    )
    r.raise_for_status()
    rows = [x.split("\t") for x in r.text.strip().splitlines() if x]
    if not rows:
        print("все источники свежие")
        return
    lines = "\n".join(f"• {html.escape(src)}: {html.escape(det)}" for src, det, _ in rows)
    tg_send(f"⚠️ <b>lire: данные не обновились</b>\nВитрины пересобраны, но эти источники старше суток:\n{lines}")
    print(lines)


@dag(
    dag_id="rizottoaria__lire_marts",
    schedule="0 4 * * *",
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    tags=["lire", "marts", "clickhouse"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=30), "on_failure_callback": on_task_failure},
    doc_md=__doc__,
)
def lire_marts():

    @task(execution_timeout=timedelta(minutes=30))
    def build_marts() -> None:
        from airflow.sdk import Variable

        build(Variable.get("CH_DBT_PASSWORD"))

    @task(execution_timeout=timedelta(minutes=5), retries=0)
    def check_freshness() -> None:
        from airflow.sdk import Variable

        alert_stale(Variable.get("CH_DBT_PASSWORD"))

    build_marts() >> check_freshness()


lire_marts()
