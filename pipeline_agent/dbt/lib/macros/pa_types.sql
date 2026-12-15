{#- The system's macros for typing delivered text (docs/dbt.md). Every macro gives the same answer
    on every warehouse the system builds in; the rules are those of the Python reader
    (pipeline_agent/runtime/sources.py), so a cleaned table holds what `sources.read` returns. -#}

{%- macro pa_null_tokens() -%}
  {{- return(var('pa_null_tokens', ['', 'NULL', 'null', 'None', 'NaN', 'nan', 'N/A'])) -}}
{%- endmacro -%}

{%- macro pa_quote(text) -%}'{{ text | replace("\\", "\\\\") | replace("'", "\\'") if target.type == 'bigquery' else text | replace("'", "''") }}'{%- endmacro -%}

{#- one character of white space, as Python's str.strip() counts it: the engines' own trim and
    their \s each leave some of these (a non-breaking space, a tab), and each a different set -#}
{%- macro pa_space() -%}[\t\n\x0B\f\r\x1C-\x1F \x{85}\x{A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}]{%- endmacro -%}

{#- the text without the white space around it -#}
{%- macro pa_strip(x) -%}
  {%- if target.type == 'bigquery' -%} regexp_replace({{ x }}, r'^{{ pa_space() }}+|{{ pa_space() }}+$', '')
  {%- else -%} regexp_replace({{ x }}, '^{{ pa_space() }}+|{{ pa_space() }}+$', '', 'g')
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_matches(x, pattern) -%}
  {%- if target.type == 'bigquery' -%} regexp_contains({{ x }}, r'{{ pattern }}')
  {%- else -%} regexp_matches({{ x }}, '{{ pattern }}')
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_try(x, type) -%}
  {%- if target.type == 'bigquery' -%} safe_cast({{ x }} as {{ type }})
  {%- else -%} try_cast({{ x }} as {{ type }})
  {%- endif -%}
{%- endmacro -%}

{#- a number, or null when it is not finite -#}
{%- macro pa_finite(x) -%}
  {%- if target.type == 'bigquery' -%} if(is_inf({{ x }}) or is_nan({{ x }}), null, {{ x }})
  {%- else -%} case when isfinite({{ x }}) then {{ x }} end
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_type(kind) -%}
  {%- set names = {'string': ['string', 'varchar'], 'int64': ['int64', 'bigint'], 'float64': ['float64', 'double'],
                   'bool': ['bool', 'boolean'], 'date': ['date', 'date'], 'datetime': ['datetime', 'timestamp'],
                   'timestamp': ['timestamp', 'timestamptz']} -%}
  {%- if kind not in names -%}{{ exceptions.raise_compiler_error("pa_type: unknown type " ~ kind) }}{%- endif -%}
  {{- names[kind][0] if target.type == 'bigquery' else names[kind][1] -}}
{%- endmacro -%}

{#- is the value empty: null, or one of the texts that stand for "no value" -#}
{%- macro pa_is_empty(x) -%}
  ({{ x }} is null or {{ pa_strip(x) }} in ({%- for t in pa_null_tokens() -%}{{ pa_quote(t) }}{{ ", " if not loop.last }}{%- endfor -%}))
{%- endmacro -%}

{#- ISO date-time text as the Python reader writes it (2027-03-01T06:13:00, fractions and an
    offset kept); null when the text is not a date-time -#}
{%- macro pa_iso_datetime(x) -%}
  {%- set s = pa_strip(x) -%}
  {%- set shape = '^[0-9]{4}-[0-9]{2}-[0-9]{2}([T ][0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]{1,6})?)?)?(Z|[+-][0-9]{2}:[0-9]{2})?$' -%}
  case when not {{ pa_matches(s, shape) }} then null
       when {{ pa_try("substr(" ~ s ~ ", 1, 10)", pa_type('date')) }} is null then null
       when length({{ s }}) > 10 and {{ pa_try("replace(substr(" ~ s ~ ", 1, 16), 'T', ' ') || ':00'", pa_type('datetime')) }} is null then null
       else substr({{ s }}, 1, 10) || 'T'
            || case when length({{ s }}) = 10 then '00:00:00'
                    when {{ pa_matches(s, '^.{10}[T ][0-9]{2}:[0-9]{2}(Z|[+-].*)?$') }} then substr({{ s }}, 12, 5) || ':00'
                    else substr({{ s }}, 12, 8) end
            || {{ pa_fraction(s) }}
            || {{ pa_offset(s) }}
  end
{%- endmacro -%}

{#- the fraction of a second as Python prints it: six digits, or nothing when it is zero -#}
{%- macro pa_fraction(s) -%}
  {%- if target.type == 'bigquery' -%}
    case when regexp_contains({{ s }}, r'[.][0-9]*[1-9]') then '.' || rpad(regexp_extract({{ s }}, r'[.]([0-9]+)'), 6, '0') else '' end
  {%- else -%}
    case when regexp_matches({{ s }}, '[.][0-9]*[1-9]') then '.' || rpad(regexp_extract({{ s }}, '[.]([0-9]+)', 1), 6, '0') else '' end
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_offset(s) -%}
  {%- if target.type == 'bigquery' -%}
    case when ends_with({{ s }}, 'Z') then '+00:00' else coalesce(regexp_extract({{ s }}, r'[0-9]([+-][0-9]{2}:[0-9]{2})$'), '') end
  {%- else -%}
    case when ends_with({{ s }}, 'Z') then '+00:00' else coalesce(nullif(regexp_extract({{ s }}, '[0-9]([+-][0-9]{2}:[0-9]{2})$', 1), ''), '') end
  {%- endif -%}
{%- endmacro -%}

{#- delivered text as its declared type; null when it is empty OR does not fit (pa_fits tells the two apart) -#}
{%- macro pa_cast(x, kind) -%}
  {%- set s = pa_strip(x) -%}
  {%- if kind == 'string' -%}
    case when {{ pa_is_empty(x) }} then null else {{ x }} end
  {%- elif kind == 'int64' -%}
    case when {{ pa_is_empty(x) }} then null when {{ pa_matches(s, '^[+-]?[0-9]+$') }} then {{ pa_try(s, pa_type('int64')) }} end
  {%- elif kind == 'float64' -%}
    case when {{ pa_is_empty(x) }} then null
         when {{ pa_matches(s, '^[+-]?([0-9]+[.]?[0-9]*|[.][0-9]+)([eE][+-]?[0-9]+)?$') }} then {{ pa_finite(pa_try(s, pa_type('float64'))) }} end
  {%- elif kind == 'bool' -%}
    case when {{ pa_is_empty(x) }} then null when lower({{ s }}) in ('true', '1') then true
         when lower({{ s }}) in ('false', '0') then false end
  {%- elif kind == 'date' -%}
    case when {{ pa_is_empty(x) }} then null else substr({{ pa_iso_datetime(x) }}, 1, 10) end
  {%- elif kind == 'datetime' -%}
    case when {{ pa_is_empty(x) }} then null else {{ pa_iso_datetime(x) }} end
  {%- else -%}
    {{ exceptions.raise_compiler_error("pa_cast: unknown type " ~ kind) }}
  {%- endif -%}
{%- endmacro -%}

{#- does the delivered text fit its declared type (an empty value fits every type) -#}
{%- macro pa_fits(x, kind) -%}
  ({{ pa_is_empty(x) }} or ({{ pa_cast(x, kind) }}) is not null)
{%- endmacro -%}
