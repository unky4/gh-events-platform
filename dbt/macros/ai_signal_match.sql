{# Does a (lowercased) value match an ai_tools seed row t? (ADR-0016, Q1) #}
{% macro ai_signal_match(value, t='t') -%}
  (({{ t }}.match = 'exact' and lower({{ value }}) = {{ t }}.pattern)
   or ({{ t }}.match = 'prefix' and startswith(lower({{ value }}), {{ t }}.pattern))
   or ({{ t }}.match = 'contains' and instr(lower({{ value }}), {{ t }}.pattern) > 0))
{%- endmacro %}
