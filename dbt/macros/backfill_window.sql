{#
  Bounded historical mart backfill window.

  Default (no vars): incremental models keep their rolling lookback window
  (max(date) - N days), exactly as before.

  Bounded backfill: pass BOTH vars, e.g.
    dbt run --select dim_race fact_race_result race_summary \
      --vars '{"backfill_start": "2009-09-01", "backfill_end": "2009-12-31"}'
  The merge then covers only that inclusive date window, so historical raw
  rows can enter the mart without a full refresh and without touching
  rows outside the window. Merge on the model unique_key makes a repeat
  run of the same window idempotent.

  Passing only one var, a malformed date, or start > end fails compilation
  loudly instead of silently falling back to the rolling window.
#}

{% macro backfill_window() %}
  {%- set start = var('backfill_start', none) -%}
  {%- set end = var('backfill_end', none) -%}
  {%- if (start is none) != (end is none) -%}
    {{ exceptions.raise_compiler_error(
      "backfill_start and backfill_end must be passed together, got start="
      ~ start ~ " end=" ~ end) }}
  {%- endif -%}
  {%- if start is not none -%}
    {%- if not modules.re.match('^\\d{4}-\\d{2}-\\d{2}$', start | string)
        or not modules.re.match('^\\d{4}-\\d{2}-\\d{2}$', end | string) -%}
      {{ exceptions.raise_compiler_error(
        "backfill_start/backfill_end must be YYYY-MM-DD dates, got start="
        ~ start ~ " end=" ~ end) }}
    {%- endif -%}
    {%- if (start | string) > (end | string) -%}
      {{ exceptions.raise_compiler_error(
        "backfill_start must be <= backfill_end, got start="
        ~ start ~ " end=" ~ end) }}
    {%- endif -%}
  {%- endif -%}
  {{ return({'start': start, 'end': end}) }}
{% endmacro %}


{# Date predicate for an incremental model's output rows.
   Bounded window when vars are set, rolling lookback otherwise.
   Only meaningful inside {% if is_incremental() %}. #}
{# max_column names the date column on {{ this }} for the rolling window;
   it differs from the filtered column for form models (as_of_race_date)
   and for aliased columns (r.race_date). #}
{% macro incremental_date_filter(column, lookback_days=7, max_column=none) %}
  {%- set w = backfill_window() -%}
  {%- if w.start is not none -%}
    {{ column }} >= date '{{ w.start }}' and {{ column }} <= date '{{ w.end }}'
  {%- else -%}
    {{ column }} >= (select max({{ max_column or column }}) - interval '{{ lookback_days }} days' from {{ this }})
  {%- endif -%}
{% endmacro %}


{# Source-side lower bound for as-of form models: rows before the output
   window are still needed as history. Bounded mode reads from
   backfill_start - history_days through backfill_end; default mode keeps
   the rolling lookback from the model's own max date. #}
{% macro incremental_source_filter(column, lookback_days, history_days) %}
  {%- set w = backfill_window() -%}
  {%- if w.start is not none -%}
    {{ column }} >= date '{{ w.start }}' - interval '{{ history_days }} days'
    and {{ column }} <= date '{{ w.end }}'
  {%- else -%}
    {{ column }} >= (select max(as_of_race_date) - interval '{{ lookback_days }} days' from {{ this }})
  {%- endif -%}
{% endmacro %}
