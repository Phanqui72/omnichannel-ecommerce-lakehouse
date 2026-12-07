{#
  fct_inventory_movements — 1 dòng / dòng phiếu kho (chưa xoá). Nguồn: int_inventory_movements.
  Phục vụ trang "Phiếu kho" (Power BI trang 1 và 4): đếm số PHIẾU = count(distinct bill_id), số lượng, giá trị.

  bill_doc_group gom kiểu phiếu Nhanh thành các nhóm người vận hành quen gọi:
    ban_hang      Phiếu bán hàng (xuất bán đơn Shopee / TikTok / Admin)
    nhap_hoan     Nhập hàng hoàn (khách trả, giao thất bại)
    chuyen_kho    Chuyển kho (cả phiếu xuất và phiếu nhập của một lần chuyển)
    nhap_ncc      Nhập hàng từ xưởng / nhà cung cấp, điều chỉnh kiểm kho thừa (gồm "Tồn đầu kỳ")
    xuat_huy      Xuất huỷ / xuất mẫu / điều chỉnh kiểm kho thiếu
  is_opening_balance: phiếu "Tồn đầu kỳ" — không phải hàng nhập thật, loại khi tính "lượng hàng nhập" (K07).
#}
select
    m.bill_line_id,
    m.bill_id,
    m.bill_date,
    m.movement_month,
    m.bill_type,
    m.direction,
    m.bill_mode,
    m.bill_mode_group,
    m.bill_mode_name,
    case
        when m.bill_mode_group = 'xuat_ban'                                   then 'ban_hang'
        when m.bill_mode_group = 'nhap_hoan'                                  then 'nhap_hoan'
        when m.bill_mode_group in ('chuyen_kho_xuat', 'chuyen_kho_nhap')      then 'chuyen_kho'
        when m.bill_mode_group = 'nhap_hang_dieu_chinh'                       then 'nhap_ncc'
        when m.bill_mode_group = 'xuat_huy_dieu_chinh'                        then 'xuat_huy'
        else 'khac'
    end                                                                      as bill_doc_group,
    case
        when m.bill_mode_group = 'xuat_ban'                                   then 'Phiếu bán hàng'
        when m.bill_mode_group = 'nhap_hoan'                                  then 'Nhập hàng hoàn'
        when m.bill_mode_group in ('chuyen_kho_xuat', 'chuyen_kho_nhap')      then 'Chuyển kho'
        when m.bill_mode_group = 'nhap_hang_dieu_chinh'                       then 'Nhập NCC / điều chỉnh thừa'
        when m.bill_mode_group = 'xuat_huy_dieu_chinh'                        then 'Xuất huỷ / điều chỉnh thiếu'
        else 'Phiếu khác'
    end                                                                      as bill_doc_group_name,
    m.is_sale_movement,
    m.is_transfer,
    coalesce(m.description, '') like '%Tồn đầu kỳ%'                         as is_opening_balance,
    m.depot_id,
    m.depot_name,
    m.depot_group,
    m.related_depot_id,
    m.order_id,
    m.supplier_id,
    m.product_id,
    m.sku_code,
    m.quantity,
    m.signed_quantity,
    m.unit_cost,
    m.movement_value,
    m.description
from {{ ref('int_inventory_movements') }} m
