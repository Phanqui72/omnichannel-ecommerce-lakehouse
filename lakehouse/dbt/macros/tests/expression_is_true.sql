{#
  Test generic: mọi dòng phải thoả một điều kiện SQL.
  Cách dùng trong yml (gắn ở mức bảng):
    data_tests:
      - expression_is_true:
          expression: "revenue_amount >= 0"
          config:
            where: "is_deleted = false"   # tuỳ chọn (config có sẵn của dbt): chỉ xét một phần bảng
  Trả về các dòng KHÔNG thoả: 0 dòng → PASS.
#}
{% test expression_is_true(model, expression) %}
select *
from {{ model }}
where not ({{ expression }})
{% endtest %}
