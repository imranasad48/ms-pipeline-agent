{#- Where each layer is built (docs/dbt.md). The runtime passes the places as vars; a model only
    says which layer it belongs to (its folder). -#}

{#- a model this run does not build (the cleaned table of a source that is up to date) is read
    where it is kept: `pa_places` names that place for the model -#}
{%- macro generate_schema_name(custom_schema_name, node) -%}
  {%- set place = var('pa_places', {}).get(node.name) -%}
  {%- set layer = (node.config.get('meta') or {}).get('pa_layer') or 'ready' -%}
  {{- place['schema'] if place else var('pa_' ~ layer ~ '_schema', target.schema) -}}
{%- endmacro -%}

{%- macro generate_alias_name(custom_alias_name=none, node=none) -%}
  {%- set place = var('pa_places', {}).get(node.name) -%}
  {%- set layer = (node.config.get('meta') or {}).get('pa_layer') or 'ready' -%}
  {{- (place['prefix'] if place else var('pa_' ~ layer ~ '_prefix', '')) ~ (custom_alias_name or node.name) -}}
{%- endmacro -%}

{#- the numbers of the rows of a source this pipeline's rules set aside (dbt/aside.py), one row each:
    `source_file`, `pa_row`. The runtime puts the table beside the build and says where -#}
{%- macro pa_aside(source_id) -%}
  {%- set place = var('pa_aside', {'schema': 'aside', 'prefix': ''}) -%}
  {{- api.Relation.create(database=target.database, schema=place['schema'], identifier=place['prefix'] ~ source_id, type='table') -}}
{%- endmacro -%}

{#- the cleaned table of one source: every declared column as its declared type, every other
    delivered column as text, and the file and period each row came from; lines that could not
    be parsed are left out (they stay in raw). A declared column a file delivered under one of its
    declared other names (aliases) is read from that name. `how`: where the names in raw are not the
    ones the plain rule gives, `read` says what each column is read from and `extra` under which name
    a further column goes on (pipeline_agent/columns.py). -#}
{%- macro pa_read_from(col, aliases, how, have) -%}
  {%- set srcs = [] -%}
  {%- set told = how.get('read', {}) -%}
  {%- for n in (told[col] if col in told else [col] + aliases.get(col, [])) if n in have -%}{%- do srcs.append(n) -%}{%- endfor -%}
  {{- return(srcs) -}}
{%- endmacro -%}

{#- the delivered text, or null where it is one of the texts that stand for "no value" in this column
    (the contract's missing_values: how.missing) -#}
{%- macro pa_said(x, how, col) -%}
  {%- set marks = how.get('missing', {}).get(col, []) -%}
  {%- if marks -%} (case when {{ pa_strip(x) }} in ({% for m in marks %}{{ pa_quote(m) }}{{ ", " if not loop.last }}{% endfor %}) then null else {{ x }} end)
  {%- else -%} {{- x -}} {%- endif -%}
{%- endmacro -%}

{#- one delivered column as its declared type: without the texts that stand for "no value", in the column's own
    unit where the contract says that this name brings another (how.units), written year first where the files
    write a date another way (how.written), and with the offset of the source's zone (how.zone) -#}
{%- macro pa_value(name, how, col, kind) -%}
  {%- set x = pa_said(adapter.quote(name), how, col) -%}
  {%- set unit = how.get('units', {}).get(name) -%}
  {%- set written = how.get('written', {}).get(col) -%}
  {%- if unit -%} {{ pa_in_unit(x, unit[0], unit[1], kind) }}
  {%- elif kind in ('date', 'datetime') -%}
    {%- set iso = pa_cast(pa_moment_text(x, written) if written else x, kind) -%}
    {%- if kind == 'datetime' and how.get('zone') -%} {{ pa_zoned(iso, how['zone']) }} {%- else -%} {{ iso }} {%- endif -%}
  {%- else -%} {{ pa_cast(x, kind, how.get('values', {}).get(col, [])) }}
  {%- endif -%}
{%- endmacro -%}

{%- macro pa_value_fits(name, how, col, kind) -%}
  {%- set x = pa_said(adapter.quote(name), how, col) -%}
  {%- set written = how.get('written', {}).get(col) -%}
  {{- pa_fits(pa_moment_text(x, written) if written else x, 'float64' if how.get('units', {}).get(name) else kind) -}}
{%- endmacro -%}

{%- macro pa_cleaned(source_id, schema, aliases={}, how={}) -%}
  {%- set rel = source('pa_raw', source_id) -%}
  {%- set have = [] -%}
  {%- if execute -%}
    {%- for c in adapter.get_columns_in_relation(rel) -%}{%- do have.append(c.name) -%}{%- endfor -%}
  {%- endif -%}
  {%- set meta = ['_source_file', '_period', '_row', '_delivery', '_unparsed'] -%}
  {%- set named = [] -%}
  {%- for col in schema -%}{%- for n in pa_read_from(col, aliases, how, have) -%}{%- do named.append(n) -%}{%- endfor -%}{%- endfor -%}
  select
  {%- for col, kind in schema.items() %}
    {%- set srcs = pa_read_from(col, aliases, how, have) %}
    {% if srcs | length == 1 -%} {{ pa_value(srcs[0], how, col, kind) }}
    {%- elif srcs | length > 1 -%} coalesce({% for n in srcs %}{{ pa_value(n, how, col, kind) }}{{ ", " if not loop.last }}{% endfor %})
    {%- else -%} cast(null as {{ pa_type('string' if kind in ('date', 'datetime') else kind) }})
    {%- endif %} as {{ adapter.quote(col) }},
  {%- endfor %}
  {%- for col in have if col not in meta and col not in named and (col not in schema or col in how.get('extra', {})) %}
    {{ pa_cast(adapter.quote(col), 'string') }} as {{ adapter.quote(how.get('extra', {}).get(col, col)) }},
  {%- endfor %}
    _source_file,
    _period,
    {% if '_row' in have %}_row{% else %}cast(null as {{ pa_type('int64') }}) as _row{% endif %}
  from {{ rel }}
  {%- if '_unparsed' in have %}
  where _unparsed is null
  {%- endif %}
{%- endmacro -%}

{#- rows of a source whose delivered text does not fit the declared type (a test: none expected) -#}
{%- macro pa_misfits(source_id, schema, aliases={}, how={}) -%}
  {%- set rel = source('pa_raw', source_id) -%}
  {%- set have = [] -%}
  {%- if execute -%}
    {%- for c in adapter.get_columns_in_relation(rel) -%}{%- do have.append(c.name) -%}{%- endfor -%}
  {%- endif -%}
  select _source_file, _row
  from {{ rel }}
  {%- set typed = [] -%}
  {%- for col, kind in schema.items() if kind != 'string' -%}
    {%- for n in pa_read_from(col, aliases, how, have) -%}{%- do typed.append((n, kind, col)) -%}{%- endfor -%}
  {%- endfor %}
  where ({% for n, kind, col in typed -%}
    not {{ pa_value_fits(n, how, col, kind) }}{{ " or " if not loop.last }}
  {%- else -%} false {%- endfor %})
  {%- if '_unparsed' in have %} and _unparsed is null{% endif %}
{%- endmacro -%}
