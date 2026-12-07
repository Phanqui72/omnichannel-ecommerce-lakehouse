{#
  fct_order_issues — "ĐƠN LỖI": đơn mà hệ thống (Nhanh) đang ghi nhận SAI hoặc CHƯA CẬP NHẬT thông tin.
  1 dòng / (đơn × loại lỗi); một đơn có thể mắc nhiều loại.

  severity:
    loi        cần người xử lý (sửa trạng thái trên Nhanh / hỏi hãng vận chuyển) — đếm vào ô "Số đơn lỗi" (trang 1)
    canh_bao   số liệu của đơn đang lệch nhưng đã biết, báo cáo vẫn tạm tính (ghi chú sai lệch)
    da_xu_ly   Nhanh ghi sai nhưng Gold đã tự sửa khi tính (chỉ để theo dõi)

  Loại lỗi:
    ket_trang_thai               (loi)      đơn đang mở quá số ngày cho phép của trạng thái (seed stuck_after_days),
                                            vd 90 ngày vẫn "Đang chuyển" dù thực tế đã giao — ví dụ điển hình
    da_giao_chua_cap_nhat        (loi)      đã có ngày giao (delivered_at) nhưng trạng thái vẫn đang xử lý / đang chuyển
    co_danh_gia_chua_thanh_cong  (loi)      khách đã đánh giá trên Shopee (tức đã nhận hàng) nhưng đơn Nhanh chưa "Thành công"
    tien_ve_am                   (canh_bao) số tiền sàn trả về âm (phí > tiền hàng)
    hoan_mot_phan_ghi_thanh_cong (canh_bao) có phiếu nhập hoàn một phần nhưng đơn vẫn "Thành công" đủ tiền (bài toán B3)
    qua_tang_co_gia              (da_xu_ly) Nhanh ghi giá cho dòng quà tặng (bài toán B1) — Gold đã đưa doanh thu quà về 0
#}
with o as (
    select o.order_id, o.created_date, o.created_at, o.delivered_at, o.status_code, o.is_negative_received,
           o.has_partial_return, o.seller_received_amount, o.is_deleted
    from {{ source('silver', 'stg_nhanh__orders') }} o
),
f as (
    select order_id, created_date, channel_code, shop_code, status_code, status_name, status_group, is_stuck,
           gift_nhanh_amount
    from {{ ref('fct_orders') }}
),
st as (
    select status_code, is_open, is_success, stuck_after_days from {{ ref('seed_nhanh_order_status') }}
),
as_of as (
    select max(data_as_of) as data_as_of from {{ ref('int_order_lines_enriched') }}
),
reviewed as (
    select distinct order_id from {{ ref('fct_reviews') }} where order_id is not null
),
base as (
    select f.*, o.delivered_at, o.is_negative_received, o.has_partial_return, o.seller_received_amount, o.is_deleted,
           st.is_open, st.is_success, st.stuck_after_days, a.data_as_of,
           date_diff('day', f.created_date, a.data_as_of) as days_since_created,
           r.order_id is not null as has_review
    from f
    join o on o.order_id = f.order_id
    join st on st.status_code = f.status_code
    cross join as_of a
    left join reviewed r on r.order_id = f.order_id
),
issues as (
    select order_id, 'ket_trang_thai' as issue_code, 'Kẹt trạng thái quá hạn' as issue_name, 'loi' as severity,
           status_name || ' đã ' || cast(days_since_created as varchar) || ' ngày (cho phép '
             || cast(stuck_after_days as varchar) || ')' as detail
    from base where is_stuck and not is_deleted
    union all
    select order_id, 'da_giao_chua_cap_nhat', 'Đã giao nhưng chưa cập nhật trạng thái', 'loi',
           'Có ngày giao ' || cast(cast(delivered_at as date) as varchar) || ' nhưng trạng thái: ' || status_name
    from base where delivered_at is not null and is_open and status_group in ('dang_xu_ly', 'dang_giao') and not is_deleted
    union all
    select order_id, 'co_danh_gia_chua_thanh_cong', 'Khách đã đánh giá nhưng đơn chưa thành công', 'loi',
           'Trạng thái Nhanh: ' || status_name
    from base where has_review and not is_success and not is_deleted
    union all
    select order_id, 'tien_ve_am', 'Tiền sàn trả về âm', 'canh_bao',
           'Tiền về ' || format('%,.0f', cast(seller_received_amount as double)) || ' đ'
    from base where is_negative_received
    union all
    select order_id, 'hoan_mot_phan_ghi_thanh_cong', 'Hoàn một phần nhưng ghi thành công đủ tiền', 'canh_bao',
           'Có phiếu nhập hoàn một phần'
    from base where has_partial_return and is_success
    union all
    select order_id, 'qua_tang_co_gia', 'Nhanh ghi giá cho quà tặng', 'da_xu_ly',
           'Giá quà trên Nhanh ' || format('%,.0f', cast(gift_nhanh_amount as double)) || ' đ (Gold tính 0)'
    from base where gift_nhanh_amount > 0
)
select
    i.order_id,
    b.created_date,
    b.channel_code,
    b.shop_code,
    b.status_code,
    b.status_name,
    b.days_since_created,
    i.issue_code,
    i.issue_name,
    i.severity,
    i.detail
from issues i
join base b on b.order_id = i.order_id
