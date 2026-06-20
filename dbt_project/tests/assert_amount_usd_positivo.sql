-- Test de umbral (exigido por la rúbrica): amount_usd debe ser siempre > 0.
-- Es un test singular: pasa si la consulta NO devuelve filas (0 violaciones).
select
    transaction_id,
    amount_usd
from {{ ref('fct_sales') }}
where amount_usd <= 0