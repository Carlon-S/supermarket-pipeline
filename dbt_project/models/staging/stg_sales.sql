-- Staging: aplana y tipa la Capa Silver.
-- Lee raw.silver_sales (estructuras JSONB anidadas) y expone UNA fila por venta
-- con columnas planas y tipadas. No aplica lógica de negocio, solo normaliza.
with source as (
    select * from {{ source('raw', 'silver_sales') }}
)

select
    id                                            as transaction_id,
    store                                         as store_id,
    (financials ->> 'raw_amount')::numeric        as raw_amount,
    financials ->> 'currency'                     as currency,
    (metadata ->> 'incomplete_history')::boolean  as incomplete_history,
    (metadata ->> 'processed_at')::timestamp      as processed_at,
    metadata ->> 'batch_id'                       as batch_id,
    status_history
from source