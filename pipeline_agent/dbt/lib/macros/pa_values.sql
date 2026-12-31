{#- What typing makes of the delivered text, counted (pipeline_agent/dbt/values.py): one row per column, kind of change
    and word, with the number of cells. The rows are those the cleaned table is made from. A wide source is read some columns
    at a time (pa_values_of), because every column read at once takes memory for every thread. -#}

{%- macro pa_count_if(x) -%} sum(case when {{ x }} then 1 else 0 end) {%- endmacro -%}

{%- macro pa_values_read(source_id, schema, aliases={}, how={}) -%}
  {%- set rel = source('pa_raw', source_id) -%}
  {%- set have = [] -%}
  {%- if execute -%}
    {%- for c in adapter.get_columns_in_relation(rel) -%}{%- do have.append(c.name) -%}{%- endfor -%}
  {%- endif -%}
  {%- set cells = [] -%}
  {%- for col, kind in schema.items() -%}
    {%- for n in pa_read_from(col, aliases, how, have) -%}{%- do cells.append((n, kind, col, loop.index0 ~ '_' ~ cells | length)) -%}{%- endfor -%}
  {%- endfor -%}
  {%- for part in cells | batch(24) %}
{{ pa_values_of(rel, have, part, how, loop.first) }}
{%- if not loop.last %}
union all
{%- endif %}
  {%- else %}
{{ pa_values_of(rel, have, [], how, true) }}
  {%- endfor %}
{%- endmacro -%}

{%- macro pa_values_of(rel, have, cells, how, rows) -%}
  {%- set out, seen = [], [] -%}
  {%- set asked = ["count(*) as pa_all"] -%}
  {%- for n, kind, col, i in cells -%}
    {%- set x, s = 'x' ~ i, 's' ~ i -%}
    {%- set words = pa_words_of(how, col) -%}
    {%- set full = s ~ " <> '' and not " ~ s ~ " in (" ~ words['in'] ~ ")" if words['list'] else s ~ " <> ''" -%}
    {%- if words['list'] -%}
      {%- do asked.append(pa_words_seen("case when " ~ s ~ " in (" ~ words['in'] ~ ") then " ~ s ~ " end") ~ " as w" ~ i) -%}
      {%- do seen.append((col, "w" ~ i)) -%}
    {%- endif -%}
    {%- set kinds = [('blank', x ~ " <> '' and " ~ s ~ " = ''", "''")] -%}
    {%- set unit, written = how.get('units', {}).get(n), how.get('written', {}).get(col) -%}
    {%- if unit -%} {%- do kinds.append(('unit', full, s)) -%} {%- endif -%}
    {%- if kind != 'string' -%} {%- do kinds.append(('cut', s ~ " <> '' and " ~ x ~ " <> " ~ s, x)) -%} {%- endif -%}
    {%- if kind in ('int64', 'float64') -%}
      {%- do kinds.append(('zeros', pa_matches(s, '^([+]|[+-]?0[0-9])'), s)) -%}
    {%- endif -%}
    {%- if kind == 'float64' and not unit -%}
      {%- do kinds.append(('digits', "length(" ~ s ~ ") > 15 and " ~ pa_matches(s, '^[+-]?[1-9][0-9]{15,}$'), s)) -%}
      {%- do kinds.append(('written', pa_matches(s, '^[+-]?[0-9]*([.][0-9]*0|[.]|[.0-9]*[eE][0-9+-]+)$|^[+-]?[.]'), s)) -%}
    {%- endif -%}
    {%- if kind == 'date' -%}
      {%- do kinds.append(('clock', full ~ " and length(" ~ s ~ ") > 10 and " ~ pa_matches(s, '[0-9]:[0-9]'), s)) -%}
      {%- if written -%} {%- do kinds.append(('written', full ~ " and not " ~ pa_matches(s, '^[0-9]{4}-[0-9]{2}-[0-9]{2}'), s)) -%} {%- endif -%}
    {%- elif kind == 'datetime' -%}
      {%- do kinds.append(('written', full ~ " and not " ~ pa_matches(s, '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'), s)) -%}
      {%- if how.get('zone') -%} {%- do kinds.append(('zone', full ~ " and not " ~ pa_matches(s, '(Z|[+-][0-9]{2}:[0-9]{2})$'), s)) -%} {%- endif -%}
    {%- endif -%}
    {%- for name, cond, eg in kinds -%}
      {%- do asked.append(pa_count_if(cond) ~ " as n" ~ i ~ "_" ~ name) -%}
      {%- if name != 'blank' -%} {%- do asked.append("max(case when " ~ cond ~ " then " ~ eg ~ " end) as e" ~ i ~ "_" ~ name) -%} {%- endif -%}
      {%- do out.append((col, name, "''" if name == 'blank' else "e" ~ i ~ "_" ~ name, "n" ~ i ~ "_" ~ name)) -%}
    {%- endfor -%}
  {%- endfor -%}
  {%- set big = target.type == 'bigquery' %}
select v.pa_col, v.pa_kind, v.pa_was, v.pa_n from (
  select {% if big %}array_concat([{% else %}unnest(list_concat([{% endif %}
    {{ pa_value_line("''", "'rows'", "''", 'pa_all' if rows else '0') }}
    {%- for col, kind, was, n in out %},
    {{ pa_value_line(pa_quote(col), "'" ~ kind ~ "'", was, n) }}
    {%- endfor %}
  ]{% for col, w in seen %},
    {% if big %}array(select as struct {{ pa_quote(col) }} as pa_col, 'word' as pa_kind, value as pa_was, count as pa_n from unnest({{ w }}) where value is not null)
    {%- else %}[{{ pa_value_line(pa_quote(col), "'word'", 'w.key', 'w.value') }} for w in map_entries({{ w }})]{% endif %}
    {%- endfor %}
  {% if big %}) as pa_lines{% else %})) as v{% endif %} from (
    select {{ asked | join(',\n      ') }}
    from (select {% for n, kind, col, i in cells %}{{ adapter.quote(n) }} as x{{ i }}, {{ pa_strip(adapter.quote(n)) }} as s{{ i }}{{ ', ' if not loop.last }}{% else %}1 as pa_one{% endfor %}
      from {{ rel }}{% if '_unparsed' in have %} where _unparsed is null{% endif %}) t) a) b
{%- if big %} cross join unnest(b.pa_lines) v{% endif %}
where v.pa_n > 0
{%- endmacro -%}

{#- the words a column holds of those given, each with its number of cells: few, so both engines count them exactly -#}
{%- macro pa_words_seen(x) -%}
  {%- if target.type == 'bigquery' -%} approx_top_count({{ x }}, 100) {%- else -%} histogram({{ x }}) {%- endif -%}
{%- endmacro -%}

{%- macro pa_value_line(col, kind, was, n) -%}
  {%- if target.type == 'bigquery' -%} struct({{ col }} as pa_col, {{ kind }} as pa_kind, {{ was }} as pa_was, {{ n }} as pa_n)
  {%- else -%} {'pa_col': {{ col }}, 'pa_kind': {{ kind }}, 'pa_was': {{ was }}, 'pa_n': cast({{ n }} as bigint)}
  {%- endif -%}
{%- endmacro -%}

{% test pa_values_read(model, source_id, declared, aliases={}, how={}) %}
{{ pa_values_read(source_id, declared, aliases, how) }}
{% endtest %}
