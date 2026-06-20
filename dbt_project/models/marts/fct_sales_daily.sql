-- Mart (grano = tienda x día): los KPIs de negocio en USD.
-- total_sales_usd y ticket_promedio_usd incluyen TODAS las ventas;
-- avg_conversion_minutes y refund_rate EXCLUYEN historiales incompletos
-- (decisión de resiliencia). n_ventas_sin_completar / incluye_ventas_sin_completar
-- avisan cuántas ventas del ingreso aún no alcanzan COMPLETED.
with fct as (
    select * from {{ ref('fct_sales') }}
)

select
    store_id,
    sale_date,
    count(*)            as n_ventas,
    sum(amount_usd)     as total_sales_usd,
    avg(amount_usd)     as ticket_promedio_usd,
    -- KPIs de ciclo de vida: se excluyen historiales incompletos (decisión de resiliencia).
    avg(conversion_minutes) filter (where not incomplete_history) as avg_conversion_minutes,
    (count(*) filter (where is_refunded and not incomplete_history))::numeric
        / nullif(count(*) filter (where not incomplete_history), 0) as refund_rate,
    -- Señal de confiabilidad del ingreso: nº de ventas incluidas en total_sales_usd
    -- y ticket_promedio_usd que aún no alcanzan el estado COMPLETED.
    count(*) filter (where completed_at is null)        as n_ventas_sin_completar,
    (count(*) filter (where completed_at is null) > 0)  as incluye_ventas_sin_completar
from fct
group by store_id, sale_date
order by store_id, sale_date