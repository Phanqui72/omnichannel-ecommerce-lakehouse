-- SCD2 hợp lệ: mỗi sản phẩm có đúng 1 phiên bản hiện tại, các phiên bản nối tiếp liền nhau (không chồng, không hở),
-- phiên bản đầu bắt đầu từ 1900-01-01 và phiên bản cuối kết thúc 9999-12-31.
-- Trả về sản phẩm sai: 0 dòng → PASS.
with v as (
    select product_id, valid_from, valid_to, is_current,
           lead(valid_from) over (partition by product_id order by valid_from) as next_from
    from {{ ref('dim_product') }}
)
select product_id,
       count_if(is_current) as current_versions,
       count_if(next_from is not null and next_from <> valid_to) as gaps,
       min(valid_from) as first_from,
       max(valid_to) as last_to
from v
group by product_id
having count_if(is_current) <> 1
    or count_if(next_from is not null and next_from <> valid_to) > 0
    or min(valid_from) <> date '1900-01-01'
    or max(valid_to) <> date '9999-12-31'
