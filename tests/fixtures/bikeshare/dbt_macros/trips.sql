-- every macro a model may use, on the rides (tests/dbt/test_macros.py states what each must give)
select
    r.ride_ref,
    cast({{ pa_instant('r.started_at') }} as {{ pa_type('string') }}) is not null as has_instant,
    cast({{ pa_date('r.started_at') }} as {{ pa_type('string') }}) as day_text,
    {{ pa_days_between("'2027-03-01'", 'r.started_at') }} as days_in,
    {{ pa_seconds_between("'2027-03-01T00:00:00+01:00'", "'2027-03-01T00:30:00Z'") }} as seconds_apart,
    {{ pa_instant("'2027-03-01T10:00:00+02:00'") }} = {{ pa_instant("'2027-03-01T08:00:00'") }} as same_instant,
    {{ pa_instant("'not a time'") }} is null as unreadable_is_null,
    {{ pa_regex_replace("'a  b   c'", '\\s+', ' ') }} as one_space,
    {{ pa_regex_replace('r.bike_ref', '[^0-9]', '') }} as bike_digits,
    {{ pa_div('-7', '2') }} as div_down,
    {{ pa_div('r.minutes', '10') }} as tens,
    {{ pa_try("'12x'", pa_type('int64')) }} is null as bad_number_is_null,
    {{ pa_matches('r.ride_ref', '^R[0-9]+-') }} as shaped,
    {{ pa_strip("'  x \t'") }} as stripped,
    {{ pa_is_empty("'  '") }} as blank,
    {{ pa_json_text("'{\"a\": {\"b\": \"z\"}, \"n\": 5}'", 'a.b') }} as json_b,
    {{ pa_json_text("'{\"a\": {\"b\": \"z\"}, \"n\": 5}'", 'n') }} as json_n,
    {{ pa_json_text("'no json'", 'a') }} is null as bad_json_is_null,
    {{ pa_quote("it's a \\ b") }} as quoted,
    (select {{ pa_string_agg('x.bike_ref', "'|'", 'x.bike_ref desc') }}
       from (select distinct bike_ref from {{ ref('cleaned_rides') }}) x) as bikes,
    r._row as row_in_file
from {{ ref('cleaned_rides') }} r
