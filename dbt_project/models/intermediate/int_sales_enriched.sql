-- Intermedio: desanida el historial y calcula la lógica de ciclo de vida.
-- jsonb_array_elements expande status_history a una fila por evento; luego se
-- colapsa a una fila por transacción con created_at, completed_at, is_refunded
-- y la duración CREATED->COMPLETED en minutos (insumo de avg_conversion_time).
with base as (
    select * from {{ ref('stg_sales') }}
),

estados as (
    select
        b.transaction_id,
        evento ->> 'status'             as status,
        (evento ->> 'date')::timestamp  as status_date
    from base b,
         lateral jsonb_array_elements(b.status_history) as evento
),

agregado as (
    select
        transaction_id,
        min(status_date) filter (where status = 'CREATED')   as created_at,
        min(status_date) filter (where status = 'COMPLETED') as completed_at,
        bool_or(status = 'REFUNDED')                         as is_refunded
    from estados
    group by transaction_id
)

select
    b.transaction_id,
    b.store_id,
    b.raw_amount,
    b.currency,
    b.incomplete_history,
    a.created_at,
    a.completed_at,
    coalesce(a.is_refunded, false) as is_refunded,
    case
        when a.created_at is not null and a.completed_at is not null
        then extract(epoch from (a.completed_at - a.created_at)) / 60.0
    end as conversion_minutes
from base b
left join agregado a using (transaction_id)