{#
  Test generic: một tổ hợp cột phải là khoá (không có 2 dòng trùng).
  Dùng khi khoá gồm nhiều cột, vd tồn kho (snapshot_date, product_id, depot_id).
  Viết lại theo cùng tên/tham số với dbt_utils để khỏi phải cài package (dbt deps cần mạng).

  Cách dùng trong yml:
    data_tests:
      - unique_combination_of_columns:
          combination: [snapshot_date, product_id, depot_id]
  Trả về các tổ hợp bị trùng: 0 dòng → PASS.
#}
{% test unique_combination_of_columns(model, combination) %}
select {{ combination | join(', ') }}, count(*) as so_dong
from {{ model }}
group by {{ combination | join(', ') }}
having count(*) > 1
{% endtest %}
