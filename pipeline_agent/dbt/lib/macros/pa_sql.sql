{#- The system's macros for what the engines write differently (docs/dbt-models.md). A model uses
    these instead of an engine's own function, so the same model builds the same table in every
    warehouse the system builds in. Arguments are SQL text: a column or an expression. -#}

{#- the instant of ISO date-time text; null when it cannot be read. Text with an offset says its instant. Text
    without one is a wall clock: `source` names the source whose zone it is in (the contract's time_zone). Where
    no zone is known the build stops and says so: a wall clock is never kept as if it were world time.
    (Only a contract from before zones could be stated is read as it always was: no offset means UTC.) -#}
{%- macro pa_instant(x, source=none) -%}
  {%- set zone = var('pa_zones', {}).get(source) if source else none -%}
  {%- set strict = [] -%}
  {%- for pid in var('pa_zones_stated', []) -%}
    {%- if model is defined and (model.name == pid or model.name.startswith(pid ~ '__') or ('/' ~ pid ~ '/') in (model.path or '')) -%}{%- do strict.append(pid) -%}{%- endif -%}
  {%- endfor -%}
  {%- set at = pa_zoned("(" ~ x ~ ")", zone) if zone and zone != 'unknown' else x -%}
  {%- set cast_to = "safe_cast(" ~ at ~ " as timestamp)" if target.type == 'bigquery' else "try_cast(" ~ at ~ " as timestamptz)" -%}
  {%- if strict and not (zone and zone != 'unknown') -%}
    case when {{ x }} is null or {{ pa_matches("cast(" ~ x ~ " as " ~ pa_type('string') ~ ")", '(Z|[+-][0-9]{2}(:?[0-9]{2})?)$') }} and length(cast({{ x }} as {{ pa_type('string') }})) > 10 then {{ cast_to }}
         else {{ pa_no_zone(x) }} end
  {%- else -%} {{ cast_to }}
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_no_zone(x) -%}
  {%- set said = "a moment without a time zone was to be kept as an instant, and the contract does not say whose clock it is (time_zone): " -%}
  {%- if target.type == 'bigquery' -%} cast(error(concat({{ pa_quote(said) }}, cast({{ x }} as string))) as timestamp)
  {%- else -%} cast(error({{ pa_quote(said) }} || cast({{ x }} as varchar)) as timestamptz)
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
  {%- if target.type == 'bigquery' -%} ((unix_micros(safe_cast({{ later }} as timestamp)) - unix_micros(safe_cast({{ earlier }} as timestamp))) / 1000000)
  {%- else -%} ((epoch_us(try_cast({{ later }} as timestamptz)) - epoch_us(try_cast({{ earlier }} as timestamptz))) / 1000000)
  {%- endif -%}
{%- endmacro -%}

{#- the moment a number counts from 1970 (world time), as ISO date-time text with its offset: on the clock of ``source``
    where its contract names one, else in world time. Null when the number is no moment before the year 10000 -#}
{%- macro pa_from_unix(x, unit='seconds', source=none) -%}
  {%- set times = {'seconds': 1000000, 'milliseconds': 1000, 'microseconds': 1}[unit] -%}
  {%- set us = "cast(round(cast(" ~ x ~ " as " ~ pa_type('float64') ~ ") * " ~ times ~ ") as " ~ pa_type('int64') ~ ")" -%}
  {%- set told = var('pa_zones', {}).get(source) if source else none -%}
  {%- set zone = told if told and told != 'unknown' else 'UTC' -%}
  case when abs(cast({{ x }} as {{ pa_type('float64') }}) * {{ times }}) < 2.5e17 then
  {%- if target.type == 'bigquery' %} format_timestamp('%Y-%m-%dT%H:%M:%E3S%Ez', timestamp_micros({{ us }}), '{{ zone }}')
  {%- elif zone == 'UTC' %} strftime(make_timestamp({{ us }}), '%Y-%m-%dT%H:%M:%S.%g+00:00')
  {%- else -%}
    {%- set here = "timezone('" ~ zone ~ "', make_timestamptz(" ~ us ~ "))" -%}
    {%- set mins = "cast((epoch_us(" ~ here ~ ") - " ~ us ~ ") / 60000000 as integer)" %} strftime({{ here }}, '%Y-%m-%dT%H:%M:%S.%g') || case when {{ mins }} < 0 then '-' else '+' end
      || lpad(cast(abs({{ mins }}) // 60 as varchar), 2, '0') || ':' || lpad(cast(abs({{ mins }}) % 60 as varchar), 2, '0')
  {%- endif %} end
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

{#- the entries of a list kept in one text (a|b|c, "a; b", ["a", "b"]), as an array: the pieces between ``separator``
    without the white space around them; of a text in brackets also without brackets and quotes. A piece with nothing
    in it is no entry. ``x`` is a column of the row (SQL text) -#}
{%- macro pa_entries_of(x, separator) -%}
  {#- the names inside are the system's own: a short one would hide a table the caller reads under the same name -#}
  {%- set text = "cast(" ~ x ~ " as " ~ pa_type('string') ~ ")" -%}
  {%- set around = "[\\[\\]{}\"' ]" -%}
  {%- set bare = pa_strip("pa_piece") -%}
  {%- set inner = pa_strip(pa_regex_replace("pa_piece", "^" ~ around ~ "+|" ~ around ~ "+$", "")) -%}
  {%- set one = "case when " ~ pa_matches(text, "^ *[\\[{].*[]}] *$") ~ " then " ~ inner ~ " else " ~ bare ~ " end" -%}
  {%- if target.type == 'bigquery' -%}
    array(select pa_one from (select {{ one }} as pa_one, pa_at from unnest(split({{ text }}, {{ pa_quote(separator) }})) as pa_piece with offset as pa_at) where pa_one <> '' order by pa_at)
  {%- else -%}
    list_filter(list_transform(string_split({{ text }}, {{ pa_quote(separator) }}), lambda pa_piece: {{ one }}), lambda pa_one: pa_one <> '')
  {%- endif -%}
{%- endmacro -%}

{#- the rows of ``relation`` once per entry of the list in its column ``list``, with the entry in a column ``entry``. A row
    whose list has no entry stays, once, with an empty ``entry``: no row is lost here -#}
{%- macro pa_entries(relation, list, separator) -%}
  {%- set found = pa_entries_of("pa_l." ~ adapter.quote(list), separator) -%}
  {%- if target.type == 'bigquery' -%}
    (select pa_l.*, entry from {{ relation }} as pa_l left join unnest({{ found }}) as entry)
  {%- else -%}
    (select pa_l.*, unnest(case when coalesce(len({{ found }}), 0) = 0 then [cast(null as varchar)] else {{ found }} end) as entry from {{ relation }} as pa_l)
  {%- endif -%}
{%- endmacro -%}

{#- how many rows ``pa_entries`` makes of a row: never less than one -#}
{%- macro pa_entry_count(x, separator) -%}
  greatest(1, coalesce({{ "array_length" if target.type == 'bigquery' else "len" }}({{ pa_entries_of(x, separator) }}), 0))
{%- endmacro -%}
