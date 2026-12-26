{# ADR-0016: an account is a bot on an event if GitHub typed it 'Bot' or its login ends in [bot]. #}
{% macro is_bot(login_col, type_col=none) -%}
  (lower({{ login_col }}) like '%[bot]'{% if type_col is not none %} or {{ type_col }} = 'Bot'{% endif %})
{%- endmacro %}
