-- Mọi (loại phiếu, kiểu phiếu) trong phiếu kho phải có trong seed_nhanh_bill_mode.
-- Kiểu phiếu mới xuất hiện mà seed chưa có → Gold không biết xếp vào nhóm nào (nhập hàng, xuất bán, chuyển kho...).
-- Cách sửa: thêm dòng vào dbt/seeds/seed_nhanh_bill_mode.csv rồi `dbt seed`.
-- Trả về các cặp chưa có trong seed: 0 dòng → PASS.
select b.bill_type, b.bill_mode, count(*) as so_dong
from {{ source('silver', 'stg_nhanh__inventory_bills') }} b
left join {{ ref('seed_nhanh_bill_mode') }} m
       on m.bill_type = b.bill_type and m.bill_mode = b.bill_mode
where m.bill_mode is null
group by 1, 2
