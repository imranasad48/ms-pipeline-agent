{#- The contract's validation checks as dbt tests (docs/dbt.md). Each test selects the offending
    rows; a check on the table as a whole selects one row that says what is wrong. The rules are
    those of the Python checks (pipeline_agent/runtime/checks.py). -#}

{%- macro pa_text_of(x) -%}cast({{ x }} as {{ pa_type('string') }}){%- endmacro -%}

{%- macro pa_blank(x) -%}({{ x }} is null or {{ pa_strip(pa_text_of(x)) }} = ''){%- endmacro -%}

{%- macro pa_columns_of(model) -%}
  {%- set have = [] -%}
  {%- if execute -%}
    {%- for c in adapter.get_columns_in_relation(model) -%}{%- do have.append(c.name) -%}{%- endfor -%}
  {%- endif -%}
  {{- return(have) -}}
{%- endmacro -%}

{#- one row saying `problem` when `gone` names columns the table lacks -#}
{%- macro pa_lacks(model, columns) -%}
  {%- set have = pa_columns_of(model) -%}
  {%- set gone = [] -%}
  {%- for c in columns if execute and c not in have -%}{%- do gone.append(c) -%}{%- endfor -%}
  {{- return(gone) -}}
{%- endmacro -%}

{%- macro pa_problem(text) -%}select {{ pa_quote(text) }} as problem{%- endmacro -%}

{#- the columns a file delivered, without the ones the platform adds to a cleaned table -#}
{%- macro pa_delivered_columns(model) -%}
  {%- set out = [] -%}
  {%- for c in pa_columns_of(model) if c not in ['_source_file', '_period', '_row', '_delivery', '_unparsed'] -%}
    {%- do out.append(c) -%}
  {%- endfor -%}
  {{- return(out) -}}
{%- endmacro -%}

{% test pa_row_count(model, min=1, max=none, equals_rows_of=none, equals_distinct_of=none) %}
with n as (select count(*) as n from {{ model }})
select 'rows' as problem, n.n as found, {{ min }} as expected from n where n.n < {{ min }}
{%- if max is not none %}
union all select 'rows above the most allowed', n.n, {{ max }} from n where n.n > {{ max }}
{%- endif %}
{%- if equals_rows_of %}
union all select {{ pa_quote('rows of ' ~ equals_rows_of) }}, n.n, s.n
from n cross join (select count(*) as n from {{ ref(equals_rows_of) }}) s where n.n <> s.n
{%- endif %}
{%- if equals_distinct_of %}
union all select {{ pa_quote('distinct ' ~ (equals_distinct_of['columns'] | join(', ')) ~ ' of ' ~ equals_distinct_of['source']) }}, n.n, s.n
from n cross join (select count(*) as n from (select distinct {% for c in equals_distinct_of['columns'] %}{{ adapter.quote(c) }}{{ ", " if not loop.last }}{% endfor %}
  from {{ ref(equals_distinct_of['source']) }}
  where {% for c in equals_distinct_of['columns'] %}{{ adapter.quote(c) }} is not null{{ " and " if not loop.last }}{% endfor %}) d) s
where n.n <> s.n
{%- if equals_distinct_of.get('one_per_record') and execute %}
{#- one row per delivered record: rows that share the identifier and differ are two records; only an
    exact copy is a repeat -#}
{%- set by = equals_distinct_of['columns'] %}
union all select {{ pa_quote('rows would be lost: same ' ~ (by | join(', ')) ~ ', other values') }}, r.n - k.n, 0
from (select count(*) as n from (select distinct {% for c in pa_delivered_columns(ref(equals_distinct_of['source'])) %}{{ adapter.quote(c) }}{{ ", " if not loop.last }}{% endfor %}
  from {{ ref(equals_distinct_of['source']) }}
  where {% for c in by %}{{ adapter.quote(c) }} is not null{{ " and " if not loop.last }}{% endfor %}) d) r
cross join (select count(*) as n from (select distinct {% for c in by %}{{ adapter.quote(c) }}{{ ", " if not loop.last }}{% endfor %}
  from {{ ref(equals_distinct_of['source']) }}
  where {% for c in by %}{{ adapter.quote(c) }} is not null{{ " and " if not loop.last }}{% endfor %}) d) k
where r.n <> k.n
{%- endif %}
{%- endif %}
{% endtest %}

{#- the total of a column against the delivered rows it is the total of, worked out from the cleaned table
    here and not by the model: rows a model leaves out, repeats included, show as a difference. A column of
    rounded amounts may differ by what rounding each row gives (never more than 0.02 times the root of the
    number of rows); a column of whole numbers must agree exactly.
    ``times``: a delivered row counts once per entry of a list, in the row itself or, with ``of`` and ``on``, in the row of
    another source that has its key. The entries are counted here from the delivered lists; a row without an entry, or
    without a row there, counts once. A key that stands for lists of different lengths there cannot be counted -#}
{% test pa_reconcile(model, column, source, equals, only=none, named=none, times=none) %}
{%- set gone = pa_lacks(model, [column]) -%}
{%- if gone %}{{ pa_problem('column(s) ' ~ (gone | join(', ')) ~ ' not in the table') }}
{%- else %}
{%- set f = pa_type('float64') %}
with t as (select coalesce(sum(cast({{ adapter.quote(column) }} as {{ f }})), 0) as v, count(*) as n,
    max(abs(cast({{ adapter.quote(column) }} as {{ f }}) - round(cast({{ adapter.quote(column) }} as {{ f }}), 0))) as part from {{ model }}),
{%- set me = adapter.quote(named or 'pa_rows') %}
{%- if times and times.get('of') %}
pa_lists as (select {% for c in times['on'].values() %}{{ adapter.quote(c) }} as pa_k{{ loop.index }}, {% endfor %}min(pa_n) as pa_times, max(pa_n) as pa_most
  from (select pa_r.*, {{ pa_entry_count('pa_r.' ~ adapter.quote(times['list']), times['separator']) }} as pa_n from {{ ref(times['of']) }} pa_r) x
  group by {% for c in times['on'] %}{{ loop.index }}{{ ", " if not loop.last }}{% endfor %}),
{%- endif %}
s as (select coalesce(sum(cast(({{ equals }}) as {{ f }}){% if times %} * {{ "coalesce(pa_lists.pa_times, 1)" if times.get('of') else pa_entry_count(me ~ '.' ~ adapter.quote(times['list']), times['separator']) }}{% endif %}), 0) as v
  from {{ ref(source) }} as {{ me }}
  {%- if times and times.get('of') %} left join pa_lists on {% for c in times['on'] %}{{ me }}.{{ adapter.quote(c) }} = pa_lists.pa_k{{ loop.index }}{{ " and " if not loop.last }}{% endfor %}{% endif %}
  {%- if only %} where {{ only }}{% endif %})
{%- if times and times.get('of') %}
select {{ pa_quote('one key of ' ~ times['of'] ~ ' has lists of different lengths in ' ~ times['list'] ~ ', so how often a row counts is not known; such keys') }} as problem, u.n as found, 0 as expected
from (select cast(count(*) as {{ f }}) as n from pa_lists where pa_times <> pa_most) u where u.n > 0
union all
{%- endif %}
select {{ pa_quote('the total of ' ~ column ~ (' is not that of the rows once per entry of ' ~ times['list'] if times else ' is not the total of the delivered rows')) }} as problem, t.v as found, s.v as expected
from t cross join s
where abs(t.v - s.v) > case when t.part > 0.000000001 then 0.02 * sqrt(t.n) else 0 end + 0.000000001 * abs(s.v) + 0.000001
{%- endif %}
{% endtest %}

{% test pa_unique(model, columns) %}
{%- set gone = pa_lacks(model, columns) -%}
{%- if gone %}{{ pa_problem('column(s) ' ~ (gone | join(', ')) ~ ' not in the table') }}
{%- else %}
select t.* from {{ model }} t join (
  select {% for c in columns %}{{ adapter.quote(c) }}{{ ", " if not loop.last }}{% endfor %}
  from {{ model }} group by {% for c in columns %}{{ adapter.quote(c) }}{{ ", " if not loop.last }}{% endfor %} having count(*) > 1) d
on {% for c in columns %}(t.{{ adapter.quote(c) }} = d.{{ adapter.quote(c) }} or (t.{{ adapter.quote(c) }} is null and d.{{ adapter.quote(c) }} is null)){{ " and " if not loop.last }}{% endfor %}
{%- endif %}
{% endtest %}

{% test pa_not_null(model, columns) %}
{%- set gone = pa_lacks(model, columns) -%}
{%- if gone %}{{ pa_problem('column(s) ' ~ (gone | join(', ')) ~ ' not in the table') }}
{%- else %}
select * from {{ model }} where {% for c in columns %}{{ pa_blank(adapter.quote(c)) }}{{ " or " if not loop.last }}{% endfor %}
{%- endif %}
{% endtest %}

{% test pa_columns(model, columns, ordered=false) %}
{%- set have = pa_columns_of(model) -%}
{%- set missing = [] -%}{%- set extra = [] -%}{%- set kept = [] -%}
{%- for c in columns if c not in have -%}{%- do missing.append(c) -%}{%- endfor -%}
{%- for c in have -%}{%- if c in columns -%}{%- do kept.append(c) -%}{%- else -%}{%- do extra.append(c) -%}{%- endif -%}{%- endfor -%}
{%- set problems = [] -%}
{%- if missing -%}{%- do problems.append('missing ' ~ (missing | join(', '))) -%}{%- endif -%}
{%- if extra -%}{%- do problems.append('unexpected ' ~ (extra | join(', '))) -%}{%- endif -%}
{%- if not problems and ordered and kept != (columns | list) -%}
  {%- do problems.append('order ' ~ (have | join(', ')) ~ ' is not ' ~ (columns | join(', '))) -%}
{%- endif -%}
{%- if execute and problems %}{{ pa_problem(problems | join('; ')) }}
{%- else %}select * from ({{ pa_problem('') }}) x where 1 = 0
{%- endif %}
{% endtest %}

{% test pa_accepted_values(model, column, values) %}
{%- if pa_lacks(model, [column]) %}{{ pa_problem('column ' ~ column ~ ' not in the table') }}
{%- else %}
select * from {{ model }} where {{ adapter.quote(column) }} is not null
  and {{ pa_text_of(adapter.quote(column)) }} not in ({% for v in values %}{{ pa_quote(v | string) }}{{ ", " if not loop.last }}{% endfor %})
{%- endif %}
{% endtest %}

{% test pa_range(model, column, min=none, max=none, min_exclusive=none, max_exclusive=none) %}
{%- if pa_lacks(model, [column]) %}{{ pa_problem('column ' ~ column ~ ' not in the table') }}
{%- else %}
{%- set num = pa_cast(pa_text_of(adapter.quote(column)), 'float64') %}
select * from {{ model }} where {{ adapter.quote(column) }} is not null and (({{ num }}) is null
  {%- if min is not none %} or ({{ num }}) < {{ min }}{% endif %}
  {%- if max is not none %} or ({{ num }}) > {{ max }}{% endif %}
  {%- if min_exclusive is not none %} or ({{ num }}) <= {{ min_exclusive }}{% endif %}
  {%- if max_exclusive is not none %} or ({{ num }}) >= {{ max_exclusive }}{% endif %})
{%- endif %}
{% endtest %}

{% test pa_format(model, column, kind, pattern=none) %}
{%- if pa_lacks(model, [column]) %}{{ pa_problem('column ' ~ column ~ ' not in the table') }}
{%- else %}
{%- set x = pa_text_of(adapter.quote(column)) %}
select * from {{ model }} where {{ adapter.quote(column) }} is not null and not coalesce(
  {%- if kind == 'regex' %} {{ pa_matches(x, '^(?:' ~ pattern ~ ')$') }}
  {%- elif kind == 'date' %} length({{ pa_strip(x) }}) = 10 and ({{ pa_iso_datetime(x) }}) is not null
  {%- else %} ({{ pa_iso_datetime(x) }}) is not null
  {%- endif %}, false)
{%- endif %}
{% endtest %}

{% test pa_foreign_key(model, column, source, source_column) %}
{%- if pa_lacks(model, [column]) %}{{ pa_problem('column ' ~ column ~ ' not in the table') }}
{%- elif pa_lacks(ref(source), [source_column]) %}{{ pa_problem(source ~ ' has no column ' ~ source_column) }}
{%- else %}
select t.* from {{ model }} t where t.{{ adapter.quote(column) }} is not null
  and {{ pa_text_of('t.' ~ adapter.quote(column)) }} not in (
    select {{ pa_text_of(adapter.quote(source_column)) }} from {{ ref(source) }} where {{ adapter.quote(source_column) }} is not null)
{%- endif %}
{% endtest %}

{#- the delivered text of every declared column fits its type (cleaned layer) -#}
{% test pa_types_hold(model, source_id, declared, aliases={}, how={}) %}
{{ pa_misfits(source_id, declared, aliases, how) }}
{% endtest %}

{#- every delivered line could be parsed (raw layer; formats read line by line) -#}
{% test pa_lines_parsed(model) %}
{%- if '_unparsed' in pa_columns_of(model) %}
select _source_file, _row, _unparsed from {{ model }} where _unparsed is not null
{%- else %}select * from ({{ pa_problem('') }}) x where 1 = 0
{%- endif %}
{% endtest %}
