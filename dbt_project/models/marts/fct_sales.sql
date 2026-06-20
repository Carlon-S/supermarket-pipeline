-- Mart (grano = transacción): Capa Gold a nivel venta.
-- Une con ref_exchange_rates y calcula amount_usd (monto normalizado a USD).
-- Arrastra las banderas is_refunded e incomplete_history y deriva sale_date
-- para la agregación diaria.
with enriched as (
    select * from {{ ref('int_sales_enriched') }}
),

rates as (
    select * from {{ ref('ref_exchange_rates') }}
)

select
    e.transaction_id,
    e.store_id,
    e.currency,
    e.raw_amount,
    {{ convertir_a_usd('e.raw_amount', 'r.rate_to_usd') }} as amount_usd,
    e.created_at,
    e.completed_at,
    e.conversion_minutes,
    e.is_refunded,
    e.incomplete_history,
    date(coalesce(e.created_at, e.completed_at)) as sale_date
from enriched e
left join rates r on e.currency = r.currency