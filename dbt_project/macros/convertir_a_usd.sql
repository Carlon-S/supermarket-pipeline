{# Macro de conversión a USD: amount_usd = monto_local / tasa_a_usd.
   El nullif(tasa, 0) evita la división por cero si la tasa fuera 0. #}
{% macro convertir_a_usd(columna_monto, columna_tasa) %}
    ({{ columna_monto }} / nullif({{ columna_tasa }}, 0))
{% endmacro %}