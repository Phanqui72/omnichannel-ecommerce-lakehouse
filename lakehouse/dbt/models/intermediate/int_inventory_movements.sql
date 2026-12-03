{#
  int_inventory_movements — 1 dòng / dòng phiếu kho CHƯA bị xoá, gắn nhóm kiểu phiếu và nhóm kho.

  Phiếu đã xoá trong Nhanh (tạo nhầm) bị loại: tồn kho của Nhanh cũng không tính các phiếu này
  (đã chứng minh bằng test assert_inventory_equals_bill_net).
  Dùng cho báo cáo nhập – xuất – tồn theo tháng: GROUP BY movement_month, depot_group, bill_mode_group.
  movement_value = signed_quantity × unit_cost (giá vốn bình quân tại thời điểm phiếu).
#}
with bills as (
    select * from {{ source('silver', 'stg_nhanh__inventory_bills') }}
    where not is_deleted
),
modes as (
    select * from {{ ref('seed_nhanh_bill_mode') }}
),
depots as (
    select depot_id, depot_name, depot_group from {{ source('silver', 'stg_nhanh__depots') }}
)

select
    b.bill_line_id,
    b.bill_id,
    b.bill_date,
    date_trunc('month', b.bill_date)                                   as movement_month,
    b.bill_type,
    case b.bill_type when 1 then 'nhap' else 'xuat' end                as direction,
    b.bill_mode,
    m.bill_mode_group,
    m.bill_mode_name,
    m.is_sale_movement,
    m.is_transfer,
    b.depot_id,
    d.depot_name,
    d.depot_group,
    b.related_depot_id,
    b.order_id,
    b.supplier_id,
    b.product_id,
    b.sku_code,
    b.quantity,
    b.signed_quantity,
    b.unit_cost,
    cast(b.signed_quantity * b.unit_cost as decimal(18, 2))            as movement_value,
    b.description
from bills b
join modes m  on m.bill_type = b.bill_type and m.bill_mode = b.bill_mode
join depots d on d.depot_id = b.depot_id
