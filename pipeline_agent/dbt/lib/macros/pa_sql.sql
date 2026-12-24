{#- The system's macros for what the engines write differently (docs/dbt-models.md). A model uses
    these instead of an engine's own function, so the same model builds the same table in every
    warehouse the system builds in. Arguments are SQL text: a column or an expression. -#}

{#- the instant of ISO date-time text (any offset; none means UTC); null when it cannot be read -#}
{%- macro pa_instant(x) -%}
  {%- if target.type == 'bigquery' -%} safe_cast({{ x }} as timestamp)
  {%- else -%} try_cast({{ x }} as timestamptz)
  {%- endif -%}
{%- endmacro -%}

{#- the calendar date written at the start of ISO date or date-time text -#}
{%- macro pa_date(x) -%}
  {{ pa_try("substr(" ~ x ~ ", 1, 10)", "date") }}
{%- endmacro -%}

{#- the workspace's day, as ISO date text. The run gives it (dbt/pipeline.py): never the engine's own
    clock, which knows nothing of a workspace that replays a history -#}
{%- macro pa_today() -%}
  {%- if not var('pa_today', none) and execute -%}{{ exceptions.raise_compiler_error("pa_today: the run gave no day") }}{%- endif -%}
  '{{ var('pa_today', '') }}'
{%- endmacro -%}

{%- macro pa_days_between(earlier, later) -%}
  {%- if target.type == 'bigquery' -%} date_diff({{ pa_date(later) }}, {{ pa_date(earlier) }}, day)
  {%- else -%} date_diff('day', {{ pa_date(earlier) }}, {{ pa_date(later) }})
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_seconds_between(earlier, later) -%}
  {%- if target.type == 'bigquery' -%} ((unix_micros({{ pa_instant(later) }}) - unix_micros({{ pa_instant(earlier) }})) / 1000000)
  {%- else -%} ((epoch_us({{ pa_instant(later) }}) - epoch_us({{ pa_instant(earlier) }})) / 1000000)
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_regex_replace(x, pattern, replacement) -%}
  {%- if target.type == 'bigquery' -%} regexp_replace({{ x }}, {{ pa_quote(pattern) }}, {{ pa_quote(replacement) }})
  {%- else -%} regexp_replace({{ x }}, {{ pa_quote(pattern) }}, {{ pa_quote(replacement) }}, 'g')
  {%- endif -%}
{%- endmacro -%}

{#- whole-number division, towards zero -#}
{%- macro pa_div(a, b) -%}
  {%- if target.type == 'bigquery' -%} div({{ a }}, {{ b }})
  {%- else -%} cast(trunc(cast({{ a }} as double) / {{ b }}) as bigint)
  {%- endif -%}
{%- endmacro -%}

{#- the values of a group as one text, in the order of ``order_by``; nulls are left out -#}
{%- macro pa_string_agg(x, separator, order_by) -%}
  string_agg({{ x }}, {{ separator }} order by {{ order_by }})
{%- endmacro -%}

{#- a field of JSON text, as text; null when the text is not JSON or has no such field -#}
{%- macro pa_json_text(x, path) -%}
  {%- if target.type == 'bigquery' -%} json_value({{ x }}, {{ pa_quote('$.' ~ path) }})
  {%- else -%} case when json_valid({{ x }}) then json_extract_string({{ x }}, {{ pa_quote('$.' ~ path) }}) end
  {%- endif -%}
{%- endmacro -%}
