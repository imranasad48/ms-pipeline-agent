{#- Where each layer is built (docs/dbt.md). The runtime passes the places as vars; a model only
    says which layer it belongs to (its folder). -#}

{%- macro generate_schema_name(custom_schema_name, node) -%}
  {%- set layer = (node.config.get('meta') or {}).get('pa_layer') or 'ready' -%}
  {{- var('pa_' ~ layer ~ '_schema', target.schema) -}}
{%- endmacro -%}

{%- macro generate_alias_name(custom_alias_name=none, node=none) -%}
  {%- set layer = (node.config.get('meta') or {}).get('pa_layer') or 'ready' -%}
  {{- var('pa_' ~ layer ~ '_prefix', '') ~ (custom_alias_name or node.name) -}}
{%- endmacro -%}

{#- the cleaned table of one source: every declared column as its declared type, every other
    delivered column as text, and the file and period each row came from; lines that could not
    be parsed are left out (they stay in raw) -#}
{%- macro pa_cleaned(source_id, schema) -%}
  {%- set rel = source('pa_raw', source_id) -%}
  {%- set have = [] -%}
  {%- if execute -%}
    {%- for c in adapter.get_columns_in_relation(rel) -%}{%- do have.append(c.name) -%}{%- endfor -%}
  {%- endif -%}
  {%- set meta = ['_source_file', '_period', '_row', '_delivery', '_unparsed'] -%}
  select
  {%- for col, kind in schema.items() %}
    {% if col in have -%} {{ pa_cast(adapter.quote(col), kind) }}
    {%- else -%} cast(null as {{ pa_type('string' if kind in ('date', 'datetime') else kind) }})
    {%- endif %} as {{ adapter.quote(col) }},
  {%- endfor %}
  {%- for col in have if col not in schema and col not in meta %}
    {{ pa_cast(adapter.quote(col), 'string') }} as {{ adapter.quote(col) }},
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
{%- macro pa_misfits(source_id, schema) -%}
  {%- set rel = source('pa_raw', source_id) -%}
  {%- set have = [] -%}
  {%- if execute -%}
    {%- for c in adapter.get_columns_in_relation(rel) -%}{%- do have.append(c.name) -%}{%- endfor -%}
  {%- endif -%}
  select _source_file, _row
  from {{ rel }}
  where ({% for col, kind in schema.items() if col in have and kind != 'string' -%}
    not {{ pa_fits(adapter.quote(col), kind) }}{{ " or " if not loop.last }}
  {%- else -%} false {%- endfor %})
  {%- if '_unparsed' in have %} and _unparsed is null{% endif %}
{%- endmacro -%}
