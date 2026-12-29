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
    {% if srcs | length == 1 -%} {{ pa_cast(adapter.quote(srcs[0]), kind) }}
    {%- elif srcs | length > 1 -%} coalesce({% for n in srcs %}{{ pa_cast(adapter.quote(n), kind) }}{{ ", " if not loop.last }}{% endfor %})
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
    {%- for n in pa_read_from(col, aliases, how, have) -%}{%- do typed.append((n, kind)) -%}{%- endfor -%}
  {%- endfor %}
  where ({% for n, kind in typed -%}
    not {{ pa_fits(adapter.quote(n), kind) }}{{ " or " if not loop.last }}
  {%- else -%} false {%- endfor %})
  {%- if '_unparsed' in have %} and _unparsed is null{% endif %}
{%- endmacro -%}
