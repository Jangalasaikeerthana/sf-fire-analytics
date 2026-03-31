{% macro classify_response_time(seconds_col) %}
    case
        when {{ seconds_col }} < 240  then 'fast (<4 min)'
        when {{ seconds_col }} < 480  then 'normal (4-8 min)'
        when {{ seconds_col }} < 900  then 'slow (8-15 min)'
        else                               'critical (>15 min)'
    end
{% endmacro %}
