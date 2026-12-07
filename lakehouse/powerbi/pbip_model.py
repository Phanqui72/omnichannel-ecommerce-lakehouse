"""
pbip_model.py — Định nghĩa MÔ HÌNH DỮ LIỆU của báo cáo Power BI (bảng, cột, quan hệ, measure DAX).
build_pbip.py đọc file này để sinh TLCN_Lakehouse.SemanticModel/model.bim.

Nguồn dữ liệu: các file Parquet do scripts/export_powerbi.py xuất vào thư mục exports/gold (tham số ExportFolder).
Kiểu cột viết tắt: s = chữ, i = số nguyên, d = số thực (gồm tiền), b = đúng/sai, date = ngày, ts = ngày giờ.
"""

# ------------------------------------------------------------------------------------------------ bảng từ Parquet
# tên bảng trong mô hình → (file parquet, "cột:kiểu,..."). Tên bảng giữ đúng tên bảng Gold để dễ đối chiếu.
TABLES = {
    "dim_date": ("dim_date", "date_day:date,year:i,quarter:i,month:i,day_of_month:i,month_start:date,week_start:date,"
                 "day_of_week:i,day_name:s,is_weekend:b,is_double_day:b,month_close_date:date,is_month_closed:b,has_data:b"),
    "dim_channel": ("dim_channel", "sale_channel_id:i,channel_code:s,channel_name:s,is_marketplace:b,platform_fee_source:s"),
    "dim_shop": ("dim_shop", "shop_code:s,shop_name:s,shop_id:s,sale_channel_id:i,channel_code:s,channel_name:s,"
                 "default_depot_id:i,default_depot_name:s,start_date:date,end_date:date,is_active:b"),
    "dim_depot": ("dim_depot", "depot_id:i,depot_code:s,depot_name:s,depot_group:s,depot_group_name:s,is_sellable_stock:b,"
                  "region:s,city_name:s"),
    "dim_product": ("dim_product", "product_id:i,sku_code:s,product_name:s,product_label:s,category_name:s,"
                    "nhanh_category_name:s,brand_name:s,is_combo:b,is_internal:b,is_active:b,is_gift_sku:b,status:i,"
                    "retail_price:d,wholesale_price:d,import_price:d,barcode:s,weight_gram:i,created_date:date,"
                    "first_sold_date:date,last_sold_date:date,activity_status:s,lead_time_days:i,supplier:s,incoming_qty:i,"
                    "next_expected_date:date,issue_count:i,issue_error_count:i,change_count:i,last_change_date:date,"
                    "data_as_of:date,launch_status:s,days_on_market:i,product_kind:s"),
    "dim_shopee_item": ("dim_shopee_item", "shop_code:s,item_id:i,item_key:s,item_name:s,main_product_id:i,main_sku_code:s,"
                        "sku_count:i,model_count:i,is_mapped:b,first_seen:date,last_seen:date"),
    "fct_orders": ("fct_orders", "order_id:i,created_at:ts,created_date:date,report_month:date,channel_code:s,shop_code:s,"
                   "depot_id:i,status_code:i,status_name:s,status_group:s,in_placed_revenue:b,in_net_revenue:b,"
                   "is_deleted:b,is_wholesale:b,is_stuck:b,has_partial_return:b,customer_key:s,line_count:i,item_qty:i,"
                   "gift_line_count:i,revenue_amount:d,gift_nhanh_amount:d,cost_amount:d,gross_profit:d,"
                   "platform_fee_amount:d,affiliate_fee_amount:d,is_fee_assumed:b,is_first_order:b"),
    "fct_order_lines": ("fct_order_lines", "order_line_id:i,order_id:i,product_id:i,created_date:date,channel_code:s,"
                        "shop_code:s,depot_id:i,status_code:i,status_group:s,in_placed_revenue:b,in_net_revenue:b,"
                        "is_deleted:b,is_wholesale:b,is_gift:b,is_from_combo:b,combo_key:i,quantity:i,revenue_amount:d,"
                        "cost_amount:d,gross_profit:d"),
    "fct_order_issues": ("fct_order_issues", "order_id:i,created_date:date,channel_code:s,shop_code:s,status_code:i,"
                         "status_name:s,days_since_created:i,issue_code:s,issue_name:s,severity:s,detail:s"),
    "fct_inventory_movements": ("fct_inventory_movements", "bill_line_id:i,bill_id:i,bill_date:date,bill_type:i,direction:s,"
                                "bill_mode_group:s,bill_mode_name:s,bill_doc_group:s,bill_doc_group_name:s,"
                                "is_opening_balance:b,depot_id:i,depot_group:s,related_depot_id:i,order_id:i,supplier_id:i,"
                                "product_id:i,quantity:i,signed_quantity:i,unit_cost:d,movement_value:d"),
    "fct_purchase_orders": ("fct_purchase_orders", "po_id:s,product_id:i,sku_code:s,supplier:s,order_date:date,"
                            "expected_date:date,received_date:date,status:s,is_open:b,quantity:i,planned_lead_days:i,"
                            "actual_lead_days:i,delay_days:i,is_late:b,is_overdue:b,lead_time_days:i,is_lead_time_default:b"),
    "fct_shopee_ads_daily": ("fct_shopee_ads_daily", "ads_date:date,shop_code:s,campaign_id:i,ad_type:s,ad_type_name:s,"
                             "ad_name:s,placement:s,item_id:i,item_key:s,product_id:i,impressions:i,clicks:i,expense:d,"
                             "broad_gmv:d,broad_orders:i,broad_units:i,direct_gmv:d,direct_orders:i,direct_units:i,data_source:s"),
    "fct_shopee_listing_daily": ("fct_shopee_listing_daily", "perf_date:date,shop_code:s,item_id:i,item_key:s,product_id:i,"
                                 "impressions:i,clicks:i,visitors:i,page_views:i,likes:i,add_to_cart_units:i,"
                                 "add_to_cart_buyers:i,placed_units:i,placed_buyers:i,placed_orders:i,placed_sales:d,"
                                 "confirmed_units:i,confirmed_orders:i,confirmed_sales:d"),
    "fct_reviews": ("fct_reviews", "comment_id:i,review_date:date,shop_code:s,item_id:i,item_key:s,model_id:i,product_id:i,"
                    "order_id:i,order_date:date,days_after_order:i,order_status_name:s,is_order_success:b,rating_star:i,"
                    "is_bad:b,comment:s,has_comment:b,image_count:i,has_reply:b,low_rating_reasons:s,reason_hang_loi:b,"
                    "reason_chat_luong:b,reason_khong_nhu_mo_ta:b,reason_giao_cham:b"),
    "fct_product_issues": ("fct_product_issues", "product_id:i,sku_code:s,product_name:s,is_active:b,is_combo:b,"
                           "issue_code:s,issue_name:s,severity:s,owner:s"),
    "fct_product_changes": ("fct_product_changes", "product_id:i,version_no:i,change_date:date,sku_code:s,product_name:s,"
                            "changed_fields:s,changed_field_count:i,is_price_change:b,is_name_change:b,is_status_change:b,"
                            "prev_retail_price:d,retail_price:d,price_change_pct:d,prev_product_name:s"),
    "fct_demand_daily": ("fct_demand_daily", "date_day:date,product_id:i,demand_units:i,demand_units_via_combo:i,gift_units:i,"
                         "placed_units:i,net_units:i,cancelled_units:i,returned_units:i,demand_orders:i,revenue_placed:d,"
                         "revenue_net:d,gross_profit_net:d,sellable_qty:i,qty_hcm:i,qty_hn:i,qty_si:i,stock_value:d,"
                         "is_stockout:b,retail_price:d"),
    "mart_revenue_profit_monthly": ("mart_revenue_profit_monthly", "report_month:date,is_month_closed:b,channel_code:s,"
                                    "shop_code:s,orders_net:i,revenue_placed:d,revenue_net:d,cogs:d,gross_profit:d,"
                                    "platform_fee:d,affiliate_fee:d,ads_cost:d,other_cost:d,contribution_profit:d,"
                                    "has_assumed_cost:b"),
    "mart_product_lifecycle_monthly": ("mart_product_lifecycle_monthly", "product_id:i,report_month:date,is_partial_month:b,"
                                       "days_in_data:i,month_on_market:i,demand_units:i,demand_units_via_combo:i,"
                                       "placed_units:i,net_units:i,returned_units:i,revenue_placed:d,revenue_net:d,"
                                       "gross_profit_net:d,demand_per_day:d,demand_per_day_3m:d,growth_3m_pct:d,"
                                       "stockout_days:i,end_sellable_qty:i,avg_retail_price:d,cumulative_units:i,"
                                       "cumulative_revenue_net:d,reviews:i,bad_reviews:i,avg_star:d,ads_expense:d,"
                                       "ads_gmv:d,lifecycle_stage:s"),
    "mart_inventory_projection": ("mart_inventory_projection", "product_id:i,method:s,data_as_of:date,stock_now:i,qty_hcm:i,"
                                  "qty_hn:i,qty_si:i,avg_daily_demand:d,avg_daily_display:i,demand_30d:d,days_left:d,"
                                  "stockout_date:date,stockout_date_with_po:date,lead_time_days:i,is_lead_time_default:b,"
                                  "arrival_if_order_today:date,incoming_qty:i,next_po_date:date,next_po_qty:i,"
                                  "overdue_po_lines:i,stock_at_next_po:d,shortage_before_po:d,demand_lead_plus_30d:d,"
                                  "suggest_order_qty:i,alert:s"),
    "mart_inventory_projection_daily": ("mart_inventory_projection_daily", "product_id:i,method:s,horizon:i,forecast_date:date,"
                                        "forecast_units:d,incoming_units:i,stock_now:i,cum_forecast:d,cum_incoming:i,"
                                        "projected_stock_no_po:d,projected_stock:d,is_projected_stockout:b"),
    "mart_forecast_accuracy": ("mart_forecast_accuracy", "method:s,category_name:s,skus:i,origins:i,actual_units_30d:d,"
                               "forecast_units_30d:d,wape_daily_pct:d,wape_30d_pct:d,wape_7d_pct:d,bias_30d_pct:d,"
                               "win_rate_pct:d"),
    "mart_product_scorecard": ("mart_product_scorecard", "product_id:i,lifecycle_stage:s,month_on_market:i,demand_90d:i,"
                               "demand_prev_90d:i,growth_90d_pct:d,revenue_net_90d:d,gross_profit_90d:d,"
                               "gross_margin_90d_pct:d,return_rate_90d_pct:d,stockout_days_90d:i,reviews_90d:i,"
                               "bad_review_90d_pct:d,avg_star_90d:d,ads_expense_90d:d,roas_90d:d,stock_now:i,"
                               "forecast_daily_ml:d,days_left_ml:d,stockout_date_ml:date,stock_alert:s,suggest_order_qty:i,"
                               "lead_time_days:i,recommendation:s,reasons:s"),
    "ml_forecast_backtest_daily": ("ml_forecast_backtest_daily", "origin_date:date,product_id:i,method:s,forecast_date:date,"
                                   "horizon:i,forecast_units:d,actual_units:d"),
    "ml_feature_importance": ("ml_feature_importance", "feature:s,importance:d,importance_std:d"),
    "ml_model_runs": ("ml_model_runs", "run_id:s,created_at:ts,data_as_of:date,model_name:s,n_skus:i,n_train_rows:i,"
                      "n_features:i,fit_seconds:d,backtest_origins:i,wape_30d_tb10:d,wape_30d_tv10:d,wape_30d_ml_gbm:d,"
                      "best_method:s"),
    # ---- giai đoạn 9: khách hàng, lãi lỗ, vận hành pipeline
    "mart_customer_rfm": ("mart_customer_rfm", "customer_no:i,first_order_date:date,last_order_date:date,cohort_month:date,"
                          "first_channel_code:s,first_shop_code:s,channel_count:i,is_multi_channel:b,orders:i,is_repeat:b,"
                          "revenue:d,gross_profit:d,avg_order_value:d,recency_days:i,r_score:i,f_score:i,m_score:i,"
                          "rfm_code:s,segment:s"),
    "mart_customer_cohort_monthly": ("mart_customer_cohort_monthly", "cohort_month:date,first_channel_code:s,months_since:i,"
                                     "activity_month:date,cohort_customers:i,active_customers:i,retention_pct:d,revenue:d,"
                                     "is_partial_month:b"),
    "mart_pnl_steps": ("mart_pnl_steps", "report_month:date,channel_code:s,shop_code:s,step_order:i,step_name:s,"
                       "step_group:s,amount:d,is_assumed:b"),
    "ops_task_runs": ("ops_task_runs", "run_id:s,mode:s,run_start:ts,run_date:date,task_id:s,map_index:i,state:s,"
                      "started_at:ts,ended_at:ts,duration_s:d,stage:s"),
    "ops_dbt_results": ("ops_dbt_results", "run_id:s,unique_id:s,resource_type:s,status:s,execution_time_s:d,failures:i,"
                        "rows_affected:i,recorded_at:ts,run_date:date,node_name:s,layer:s"),
    "ops_storage": ("ops_storage", "run_id:s,bucket:s,layer:s,objects:i,total_bytes:i,data_bytes:i,recorded_at:ts,run_date:date"),
    "ops_table_inventory": ("ops_table_inventory", "layer:s,schema_name:s,table_name:s,row_count:i,counted_at:ts"),
    # ---- giai đoạn 10: kết quả học máy (scripts/ml_models.py, ml_forecast.py)
    "ml_model_metrics": ("ml_model_metrics", "task:s,task_name:s,model:s,model_name:s,metric:s,value:d,is_best_model:b,"
                         "is_primary_metric:b,higher_is_better:b,n_train:i,n_test:i,note:s"),
    "ml_model_curves": ("ml_model_curves", "task:s,model:s,curve:s,x:d,y:d"),
    "ml_model_feature_importance": ("ml_model_feature_importance", "task:s,model:s,feature:s,importance:d"),
    "ml_m1_risk_deciles": ("ml_m1_risk_deciles", "risk_decile:i,orders:i,failed:i,failed_rate:d,avg_score:d,revenue:d"),
    "ml_m1_open_orders": ("ml_m1_open_orders", "order_id:i,created_date:date,channel_code:s,shop_code:s,status_group:s,"
                          "revenue:d,risk_score:d,risk_level:s"),
    "ml_m2_cluster_profile": ("ml_m2_cluster_profile", "cluster:i,cluster_name:s,customers:i,share_customers:d,avg_recency:d,"
                              "avg_orders:d,avg_revenue:d,revenue:d,share_revenue:d"),
    "ml_m2_cluster_vs_rfm": ("ml_m2_cluster_vs_rfm", "cluster_name:s,segment:s,first_channel_code:s,customers:i,revenue:d"),
    "ml_m3_score_summary": ("ml_m3_score_summary", "segment:s,first_channel:s,score_decile:i,customers:i,avg_score:d,"
                            "expected_buyers:d,revenue:d"),
    "ml_m3_top_customers": ("ml_m3_top_customers", "customer_no:i,segment:s,first_channel:s,score:d,recency:i,orders:i,revenue:d"),
    "ml_m4_top_terms": ("ml_m4_top_terms", "term:s,weight:d,polarity:s"),
    "ml_m4_flagged_reviews": ("ml_m4_flagged_reviews", "comment_id:s,review_date:date,product_id:i,shop_code:s,rating_star:i,"
                              "prob_bad:d,flag:s,comment:s"),
    "ml_m5_rules": ("ml_m5_rules", "rule_size:i,main_product_id:i,antecedent_ids:s,antecedent:s,consequent_id:i,consequent:s,"
                    "support:d,confidence:d,lift:d,orders_both:i,test_confidence:d,test_support_orders:i,already_combo:b,"
                    "suggest_new_combo:b"),
    "ml_m7_anomalies": ("ml_m7_anomalies", "level:s,key:s,product_id:i,d:date,value:d,expected:d,z:d,if_score:d,method:s,"
                        "kind:s,explain:s,is_double_day:i"),
    "ml_m8_centroids": ("ml_m8_centroids", "cluster:i,cluster_name:s,month_index:i,month:date,value:d,products:i"),
    "ml_m8_product_clusters": ("ml_m8_product_clusters", "product_id:i,cluster:i,cluster_name:s,trend:d,volatility:d,"
                               "avg_monthly_units:d,rule_stage:s"),
    "ml_m9_item_reco": ("ml_m9_item_reco", "item_key:s,shop_code:s,product_id:i,spend:d,gmv:d,days:i,roas:d,fee_pct:d,"
                        "breakeven_roas:d,marginal_roas:d,recommendation:s"),
    "ml_m9_budget_curve": ("ml_m9_budget_curve", "multiplier:d,spend:d,pred_gmv:d,pred_roas:d"),
}

# Bảng dựng trong Power Query (không có file riêng)
M_TABLES = {
    # Combo: từ dim_product (is_combo) + 1 dòng "Bán lẻ" (combo_key = 0) cho dòng đơn KHÔNG đi qua combo
    "dim_combo": ("combo_key:i,combo_name:s,combo_is_active:b", """let
    Source = Parquet.Document(File.Contents(ExportFolder & "dim_product.parquet")),
    Combos = Table.SelectRows(Source, each [is_combo] = true),
    Picked = Table.SelectColumns(Combos, {"product_id", "product_label", "is_active"}),
    Renamed = Table.RenameColumns(Picked, {{"product_id", "combo_key"}, {"product_label", "combo_name"}, {"is_active", "combo_is_active"}}),
    Retail = #table(type table [combo_key = Int64.Type, combo_name = text, combo_is_active = logical], {{0, "Bán lẻ (không qua combo)", true}}),
    Combined = Table.Combine({Retail, Renamed}),
    Typed = Table.TransformColumnTypes(Combined, {{"combo_key", Int64.Type}, {"combo_name", type text}, {"combo_is_active", type logical}})
in
    Typed"""),
    # Phương pháp dự báo (slicer chọn phương pháp cho trang 8–9)
    "dim_method": ("method:s,method_name:s,method_order:i", """let
    Source = #table(type table [method = text, method_name = text, method_order = Int64.Type], {
        {"tb10", "Trung bình 10 ngày", 1},
        {"tv10", "Trung vị 10 ngày", 2},
        {"hw", "Holt-Winters", 3},
        {"ridge", "Hồi quy Ridge", 4},
        {"rf", "Random Forest", 5},
        {"ml_gbm", "Học máy (Gradient Boosting)", 6}})
in
    Source"""),
    # Bài toán học máy (từ ml_model_metrics): slicer chung cho chỉ số / đường cong / tầm quan trọng đặc trưng
    "dim_ml_task": ("task:s,task_label:s", """let
    Source = Parquet.Document(File.Contents(ExportFolder & "ml_model_metrics.parquet")),
    Picked = Table.SelectColumns(Source, {"task", "task_name"}),
    Distinct = Table.Distinct(Picked, {"task"}),
    Labeled = Table.AddColumn(Distinct, "task_label", each Text.Upper([task]) & " · " & [task_name], type text),
    Out = Table.SelectColumns(Labeled, {"task", "task_label"}),
    Typed = Table.TransformColumnTypes(Out, {{"task", type text}, {"task_label", type text}})
in
    Typed"""),
    # Lần chạy pipeline (từ ops_task_runs): để lọc chung 3 bảng ops theo lần chạy
    "dim_run": ("run_id:s,mode:s,run_start:ts", """let
    Source = Parquet.Document(File.Contents(ExportFolder & "ops_task_runs.parquet")),
    Picked = Table.SelectColumns(Source, {"run_id", "mode", "run_start"}),
    Grouped = Table.Group(Picked, {"run_id"}, {{"mode", each List.Max([mode]), type text}, {"run_start", each List.Min([run_start]), type datetime}}),
    Typed = Table.TransformColumnTypes(Grouped, {{"run_id", type text}, {"mode", type text}, {"run_start", type datetime}})
in
    Typed"""),
}

# ------------------------------------------------------------------------------------------------ cột tính (DAX)
# (bảng, tên cột, biểu thức, kiểu dữ liệu, cột sắp xếp)
CALC_COLUMNS = [
    ("dim_date", "Tháng", 'FORMAT(dim_date[month_start], "MM/yyyy")', "string", "month_start"),
    ("dim_date", "Thứ", 'SWITCH(dim_date[day_of_week], 1, "T2", 2, "T3", 3, "T4", 4, "T5", 5, "T6", 6, "T7", "CN")',
     "string", "day_of_week"),
    ("fct_orders", "Giai đoạn đơn",
     'SWITCH(TRUE(), fct_orders[status_code] IN {54, 56, 57}, "1. Mới / chờ xác nhận", '
     'fct_orders[status_code] IN {42, 43}, "2. Ở kho (đóng gói)", fct_orders[status_code] = 59, "3. Đang giao", '
     'fct_orders[status_group] = "thanh_cong", "4. Thành công", fct_orders[status_group] = "hoan", "5. Hoàn", "6. Huỷ")',
     "string", None),
    ("dim_product", "Trạng thái kinh doanh",
     'SWITCH(dim_product[launch_status], "sap_ban", "Sắp bán (chưa có đơn)", "moi_ra_mat", "Mới ra mắt (≤ 60 ngày)", '
     '"dang_ban", "Đang bán", "ngung_kinh_doanh", "Ngừng kinh doanh", "qua_tang", "Quà tặng", "noi_bo", "Mã nội bộ", '
     'dim_product[launch_status])', "string", None),
    ("dim_product", "Tình trạng tồn",
     'SWITCH(dim_product[activity_status], "dang_ban", "Đang bán", "het_hang", "Hết hàng", "hang_chet", "Hàng chết", '
     '"moi", "Mới", "qua_tang", "Quà tặng", "ngung_con_ton", "Ngừng nhưng còn tồn", "ngung_kinh_doanh", "Ngừng kinh doanh", '
     '"(combo / nội bộ)")', "string", None),
    ("fct_product_issues", "Bộ phận cần bổ sung",
     'SWITCH(fct_product_issues[owner], "nhap_hang", "Nhập hàng / tạo SP", "mua_hang", "Mua hàng", '
     '"quan_tri", "Quản trị danh mục", "san_tmdt", "Sàn TMĐT", fct_product_issues[owner])', "string", None),
    ("fct_product_issues", "Mức độ", 'IF(fct_product_issues[severity] = "loi", "Lỗi", "Cảnh báo")', "string", None),
    ("fct_order_issues", "Mức độ",
     'SWITCH(fct_order_issues[severity], "loi", "Lỗi – cần xử lý", "canh_bao", "Cảnh báo số liệu", "Đã tự sửa ở Gold")',
     "string", None),
    ("mart_inventory_projection", "Cảnh báo",
     'SWITCH(mart_inventory_projection[alert], "het_hang", "1. Hết hàng", "dat_hang_ngay", "2. Đặt hàng ngay", '
     '"sap_dat_hang", "3. Sắp cần đặt", "on_dinh", "4. Ổn định", "ton_nhieu", "5. Tồn nhiều", "6. Không có nhu cầu")',
     "string", None),
    ("mart_product_scorecard", "Đề xuất",
     'SWITCH(mart_product_scorecard[recommendation], "nhap_them", "Nhập thêm", "duy_tri", "Duy trì", "theo_doi", "Theo dõi", '
     '"ngung_ban", "Cân nhắc ngừng bán", "xa_hang", "Xả hàng tồn", "da_ngung", "Đã ngừng", "qua_tang", "Quà tặng", "")',
     "string", None),
    ("mart_product_scorecard", "Giai đoạn vòng đời",
     'SWITCH(mart_product_scorecard[lifecycle_stage], "gioi_thieu", "Giới thiệu", "tang_truong", "Tăng trưởng", '
     '"bao_hoa", "Bão hoà", "suy_giam", "Suy giảm", "ngung_ban", "Ngừng bán được", "Chưa bán")', "string", None),
    ("mart_product_lifecycle_monthly", "Giai đoạn",
     'SWITCH(mart_product_lifecycle_monthly[lifecycle_stage], "gioi_thieu", "Giới thiệu", "tang_truong", "Tăng trưởng", '
     '"bao_hoa", "Bão hoà", "suy_giam", "Suy giảm", "ngung_ban", "Ngừng bán được", "Chưa bán")', "string", None),
    ("ml_feature_importance", "Đặc trưng",
     'SWITCH(ml_feature_importance[feature], "m7", "TB 7 ngày", "m10", "TB 10 ngày", "med10", "Trung vị 10 ngày", '
     '"m28", "TB 28 ngày", "m56", "TB 56 ngày", "m90", "TB 90 ngày", "sd28", "Độ lệch 28 ngày", "max28", "Max 28 ngày", '
     '"zero28", "% ngày 0 bán (28)", "so10", "Ngày hết hàng (10)", "stock", "Tồn hiện tại", "days_since_sale", '
     '"Ngày từ lần bán cuối", "age", "Tuổi SKU", "price", "Giá", "price_chg28", "Đổi giá 28 ngày", "category", "Nhóm hàng", '
     '"dow_ratio", "Hệ số thứ trong tuần", "ly_level", "Cùng kỳ năm trước", "ly_growth", "Tăng trưởng so năm trước", '
     '"h", "Số ngày tới (h)", "t_dow", "Thứ của ngày dự báo", "t_dom", "Ngày trong tháng", "t_month", "Tháng", '
     '"t_double_day", "Ngày đôi", "t_double_eve", "Trước ngày đôi", ml_feature_importance[feature])', "string", None),
    # ---- giai đoạn 9
    ("dim_shop", "Kênh (shop)", 'SWITCH(dim_shop[channel_code], "shopee", "Shopee", "tiktok", "TikTok Shop", '
     '"admin", "Admin / sỉ", dim_shop[channel_name])', "string", None),
    ("mart_customer_rfm", "Thứ tự phân khúc", 'SWITCH(mart_customer_rfm[segment], "vip", 1, "trung_thanh", 2, '
     '"tiem_nang", 3, "moi", 4, "can_cham_soc", 5, "nguy_co_mat", 6, "ngu_dong", 7, 8)', "int64", None),
    ("mart_customer_rfm", "Phân khúc", 'SWITCH(mart_customer_rfm[segment], "vip", "1. VIP", "trung_thanh", "2. Trung thành", '
     '"tiem_nang", "3. Tiềm năng", "moi", "4. Khách mới", "can_cham_soc", "5. Cần chăm sóc", "nguy_co_mat", '
     '"6. Nguy cơ mất", "ngu_dong", "7. Ngủ đông", "8. Đã mất")', "string", "Thứ tự phân khúc"),
    ("mart_customer_rfm", "Hành động gợi ý", 'SWITCH(mart_customer_rfm[segment], "vip", "Ưu đãi riêng, mời dùng thử SP mới", '
     '"trung_thanh", "Tích điểm, combo mua kèm", "tiem_nang", "Voucher đơn thứ 3, gợi ý SP liên quan", '
     '"moi", "Chăm sóc sau mua, hướng dẫn dùng", "can_cham_soc", "Nhắc mua lại đúng chu kỳ dùng", '
     '"nguy_co_mat", "Gửi ưu đãi giữ chân ngay", "ngu_dong", "Chiến dịch kéo lại theo mùa / ngày đôi", '
     '"Không ưu tiên chi phí")', "string", None),
    ("mart_customer_rfm", "Số đơn đã mua", 'SWITCH(TRUE(), mart_customer_rfm[orders] >= 6, "6+ đơn", '
     'mart_customer_rfm[orders] >= 4, "4–5 đơn", FORMAT(mart_customer_rfm[orders], "0") & " đơn")', "string", "f_score"),
    ("mart_customer_rfm", "Kênh mua đầu", 'SWITCH(mart_customer_rfm[first_channel_code], "shopee", "Shopee", '
     '"tiktok", "TikTok Shop", "admin", "Admin / sỉ", mart_customer_rfm[first_channel_code])', "string", None),
    ("mart_customer_cohort_monthly", "Tháng mua đầu", 'FORMAT(mart_customer_cohort_monthly[cohort_month], "yyyy-MM")',
     "string", None),
    ("mart_customer_cohort_monthly", "Kênh mua đầu", 'SWITCH(mart_customer_cohort_monthly[first_channel_code], '
     '"shopee", "Shopee", "tiktok", "TikTok Shop", "admin", "Admin / sỉ", mart_customer_cohort_monthly[first_channel_code])',
     "string", None),
    ("mart_pnl_steps", "Bước P&L", "mart_pnl_steps[step_name]", "string", "step_order"),
    ("dim_run", "Lần chạy", 'FORMAT(dim_run[run_start] + TIME(7, 0, 0), "dd/MM HH:mm") & " · " & '
     'IF(dim_run[mode] = "full", "toàn bộ", "tăng dần")', "string", "run_start"),
    ("ops_dbt_results", "Kết quả", 'SWITCH(ops_dbt_results[status], "pass", "Đạt", "success", "Thành công", '
     '"warn", "Cảnh báo", "error", "Lỗi", "fail", "Lỗi", "skipped", "Bỏ qua", ops_dbt_results[status])', "string", None),
    ("ml_model_metrics", "Bài toán", 'UPPER(ml_model_metrics[task]) & " · " & ml_model_metrics[task_name]', "string", None),
    ("ml_model_metrics", "Mô hình", 'ml_model_metrics[model_name] & IF(ml_model_metrics[is_best_model], "  ★", "")',
     "string", None),
    ("ml_model_metrics", "Chỉ số", 'SWITCH(ml_model_metrics[metric], "roc_auc", "ROC-AUC", "pr_auc", "PR-AUC", "precision_top10", "Precision top 10%", "recall_top10", "Recall top 10%", "lift_top10", "Lift top 10%", "base_rate", "Tỉ lệ nền", "brier", "Brier", "fit_seconds", "Thời gian học (giây)", "silhouette", "Silhouette", "k", "Số cụm K", "inertia", "Inertia", "so_cum", "Số cụm", "ti_le_nhieu", "Tỉ lệ điểm nhiễu", "ari_vs_rfm_rule", "ARI so với RFM luật", "f1_bad", "F1 (đánh giá xấu)", "precision_bad", "Precision (xấu)", "recall_bad", "Recall (xấu)", "f1_macro", "F1 macro", "f1_micro", "F1 micro (lý do)", "so_danh_gia_lech_sao", "Số đánh giá lệch sao", "confidence_tb_kiem_tra", "Confidence TB (kiểm tra)", "confidence_tb_hoc", "Confidence TB (học)", "lift_tb", "Lift TB", "so_luat", "Số luật", "so_goi_y_combo_moi", "Gợi ý combo mới", "so_gio_hoc", "Số giỏ học", "so_cap_pho_bien", "Cặp phổ biến", "so_bo_ba_pho_bien", "Bộ ba phổ biến", "ti_le_bat_thuong", "Tỉ lệ ngày bất thường", "ty_le_bat_ngay_doi", "% ngày đôi phát hiện", "ti_le_chua_giai_thich", "% chưa giải thích", "jaccard_voi_zscore", "Trùng với z-score", "ari_vs_kmeans", "ARI so với K-Means", "ari_vs_rule_stage", "ARI so với vòng đời luật", "r2", "R²", "mae_log", "MAE (log)", "mape_gmv_tong", "Sai số tổng doanh số", "do_co_gian", "Độ co giãn β", "wape_30d", "WAPE 30 ngày", "wape_daily", "WAPE ngày", "bias_30d", "Bias 30 ngày", "do_co_gian_mo_phong", "β dùng mô phỏng", "f1_chat_luong", "F1: chất lượng kém", "f1_giao_cham", "F1: giao chậm", "f1_hang_loi", "F1: hàng lỗi", "f1_khong_nhu_mo_ta", "F1: không như mô tả", ml_model_metrics[metric])', "string", None),
    ("ml_model_curves", "Mô hình", 'SWITCH(ml_model_curves[model], "logreg", "Logistic Regression", "rf", "Random Forest", "gbm", "Gradient Boosting", "kmeans", "K-Means", "dbscan", "DBSCAN", "agglomerative", "Agglomerative (Ward)", "nb", "Naive Bayes", "svm", "Linear SVM", "loglog", "Hồi quy log-log", "apriori", "Apriori", "tb10", "Trung bình 10 ngày", "tv10", "Trung vị 10 ngày", "hw", "Holt-Winters", "ridge", "Hồi quy Ridge", "ml_gbm", "Gradient Boosting", ml_model_curves[model])', "string", None),
    ("ml_model_feature_importance", "Mô hình", 'SWITCH(ml_model_feature_importance[model], "logreg", "Logistic Regression", "rf", "Random Forest", "gbm", "Gradient Boosting", "kmeans", "K-Means", "dbscan", "DBSCAN", "agglomerative", "Agglomerative (Ward)", "nb", "Naive Bayes", "svm", "Linear SVM", "loglog", "Hồi quy log-log", "apriori", "Apriori", "tb10", "Trung bình 10 ngày", "tv10", "Trung vị 10 ngày", "hw", "Holt-Winters", "ridge", "Hồi quy Ridge", "ml_gbm", "Gradient Boosting", ml_model_feature_importance[model])', "string", None),
    ("ml_m3_score_summary", "Phân khúc", 'SWITCH(ml_m3_score_summary[segment], "vip", "1. VIP", "trung_thanh", '
     '"2. Trung thành", "tiem_nang", "3. Tiềm năng", "moi", "4. Khách mới", "can_cham_soc", "5. Cần chăm sóc", '
     '"nguy_co_mat", "6. Nguy cơ mất", "ngu_dong", "7. Ngủ đông", "8. Đã mất")', "string", None),
    ("ml_m2_cluster_vs_rfm", "Phân khúc", 'SWITCH(ml_m2_cluster_vs_rfm[segment], "vip", "1. VIP", "trung_thanh", '
     '"2. Trung thành", "tiem_nang", "3. Tiềm năng", "moi", "4. Khách mới", "can_cham_soc", "5. Cần chăm sóc", '
     '"nguy_co_mat", "6. Nguy cơ mất", "ngu_dong", "7. Ngủ đông", "8. Đã mất")', "string", None),
    ("ml_m8_product_clusters", "Vòng đời (luật)", 'SWITCH(ml_m8_product_clusters[rule_stage], "gioi_thieu", "Giới thiệu", '
     '"tang_truong", "Tăng trưởng", "bao_hoa", "Bão hoà", "suy_giam", "Suy giảm", "ngung_ban", "Ngừng bán được", '
     '"chua_ban", "Chưa bán", "Không có")', "string", None),
    ("ml_m7_anomalies", "Tháng", 'FORMAT(ml_m7_anomalies[d], "yyyy-MM")', "string", None),
    ("ops_dbt_results", "Loại nút", 'SWITCH(ops_dbt_results[resource_type], "model", "Model", "test", "Test", '
     '"seed", "Seed", ops_dbt_results[resource_type])', "string", None),
]

# ------------------------------------------------------------------------------------------------ quan hệ
# (bảng nhiều, cột, bảng một, cột). Một chiều, nhiều-một. Không nối bảng dim với nhau để tránh đường lọc mơ hồ.
RELATIONSHIPS = [
    ("fct_orders", "created_date", "dim_date", "date_day"),
    ("fct_orders", "shop_code", "dim_shop", "shop_code"),
    ("fct_orders", "channel_code", "dim_channel", "channel_code"),
    ("fct_order_lines", "created_date", "dim_date", "date_day"),
    ("fct_order_lines", "product_id", "dim_product", "product_id"),
    ("fct_order_lines", "shop_code", "dim_shop", "shop_code"),
    ("fct_order_lines", "channel_code", "dim_channel", "channel_code"),
    ("fct_order_lines", "combo_key", "dim_combo", "combo_key"),
    ("fct_order_issues", "created_date", "dim_date", "date_day"),
    ("fct_order_issues", "shop_code", "dim_shop", "shop_code"),
    ("fct_order_issues", "channel_code", "dim_channel", "channel_code"),
    ("fct_inventory_movements", "bill_date", "dim_date", "date_day"),
    ("fct_inventory_movements", "product_id", "dim_product", "product_id"),
    ("fct_inventory_movements", "depot_id", "dim_depot", "depot_id"),
    ("fct_purchase_orders", "order_date", "dim_date", "date_day"),
    ("fct_purchase_orders", "product_id", "dim_product", "product_id"),
    ("fct_shopee_ads_daily", "ads_date", "dim_date", "date_day"),
    ("fct_shopee_ads_daily", "shop_code", "dim_shop", "shop_code"),
    ("fct_shopee_ads_daily", "product_id", "dim_product", "product_id"),
    ("fct_shopee_ads_daily", "item_key", "dim_shopee_item", "item_key"),
    ("fct_shopee_listing_daily", "perf_date", "dim_date", "date_day"),
    ("fct_shopee_listing_daily", "shop_code", "dim_shop", "shop_code"),
    ("fct_shopee_listing_daily", "product_id", "dim_product", "product_id"),
    ("fct_shopee_listing_daily", "item_key", "dim_shopee_item", "item_key"),
    ("fct_reviews", "review_date", "dim_date", "date_day"),
    ("fct_reviews", "shop_code", "dim_shop", "shop_code"),
    ("fct_reviews", "product_id", "dim_product", "product_id"),
    ("fct_reviews", "item_key", "dim_shopee_item", "item_key"),
    ("fct_product_issues", "product_id", "dim_product", "product_id"),
    ("fct_product_changes", "change_date", "dim_date", "date_day"),
    ("fct_product_changes", "product_id", "dim_product", "product_id"),
    ("fct_demand_daily", "date_day", "dim_date", "date_day"),
    ("fct_demand_daily", "product_id", "dim_product", "product_id"),
    ("mart_revenue_profit_monthly", "report_month", "dim_date", "date_day"),
    ("mart_revenue_profit_monthly", "shop_code", "dim_shop", "shop_code"),
    ("mart_product_lifecycle_monthly", "product_id", "dim_product", "product_id"),
    ("mart_inventory_projection", "product_id", "dim_product", "product_id"),
    ("mart_inventory_projection", "method", "dim_method", "method"),
    ("mart_inventory_projection_daily", "product_id", "dim_product", "product_id"),
    ("mart_inventory_projection_daily", "method", "dim_method", "method"),
    ("mart_inventory_projection_daily", "forecast_date", "dim_date", "date_day"),
    ("mart_forecast_accuracy", "method", "dim_method", "method"),
    ("mart_product_scorecard", "product_id", "dim_product", "product_id"),
    ("ml_forecast_backtest_daily", "product_id", "dim_product", "product_id"),
    ("ml_forecast_backtest_daily", "method", "dim_method", "method"),
    ("ml_forecast_backtest_daily", "forecast_date", "dim_date", "date_day"),
    # ---- giai đoạn 9. Khách hàng: KHÔNG nối với dim_date (RFM / cohort là ảnh chụp tại ngày dữ liệu cuối)
    ("mart_customer_rfm", "first_channel_code", "dim_channel", "channel_code"),
    ("mart_customer_cohort_monthly", "first_channel_code", "dim_channel", "channel_code"),
    ("mart_pnl_steps", "report_month", "dim_date", "date_day"),
    ("mart_pnl_steps", "shop_code", "dim_shop", "shop_code"),
    ("ops_task_runs", "run_id", "dim_run", "run_id"),
    ("ops_dbt_results", "run_id", "dim_run", "run_id"),
    ("ops_storage", "run_id", "dim_run", "run_id"),
    # ---- giai đoạn 10: học máy
    ("ml_model_metrics", "task", "dim_ml_task", "task"),
    ("ml_model_curves", "task", "dim_ml_task", "task"),
    ("ml_model_feature_importance", "task", "dim_ml_task", "task"),
    ("ml_m4_flagged_reviews", "product_id", "dim_product", "product_id"),
    ("ml_m7_anomalies", "product_id", "dim_product", "product_id"),
    ("ml_m8_product_clusters", "product_id", "dim_product", "product_id"),
    ("ml_m9_item_reco", "item_key", "dim_shopee_item", "item_key"),
]

# ------------------------------------------------------------------------------------------------ measure DAX
# Mọi measure nằm trong bảng "Đo lường". (tên, DAX, định dạng, thư mục)
N0, N1, N2, P1, D = "#,0", "#,0.0", "#,0.00", "0.0%", "dd/MM/yyyy"
TR = '#,0.0" tr"'            # định dạng của measure "<tên> (tr)" = giá trị / 1.000.000
# Measure tiền: build_pbip.py sinh thêm "<tên> (tr)" (đơn vị triệu đồng) và dùng bản này trong thẻ số.
# (Power BI KHÔNG hỗ trợ thu nhỏ bằng dấu phẩy "#,0,," trong formatString của measure — đã thử, thẻ vẫn hiện đủ
#  12 chữ số và bị cắt; biểu đồ thì tự đổi đơn vị K / M nên không cần.)
MONEY_MEASURES = {"Doanh thu đặt", "Doanh thu thực nhận", "Lãi gộp (ước tính)", "Phí sàn", "Doanh thu đặt kỳ trước",
                  "Lợi nhuận đóng góp (tháng)", "Chi phí QC", "Doanh số QC", "Doanh số listing", "Doanh thu SKU",
                  "Doanh thu thực nhận (tháng)", "Lãi gộp (tháng)", "Chi phí QC (tháng)", "Doanh thu 90 ngày",
                  "P&L doanh thu", "P&L giá vốn", "P&L phí sàn & affiliate", "P&L quảng cáo", "P&L chi phí khác",
                  "P&L lãi đóng góp", "Doanh thu đơn mua lại"}
_ML = 'VAR m = SELECTEDVALUE(dim_method[method], "ml_gbm") RETURN '
MEASURES = [
    # ---- mốc thời gian
    ("Ngày dữ liệu cuối", "CALCULATE(MAX(fct_demand_daily[date_day]), REMOVEFILTERS())", D, "0 Thời gian"),
    ("Ngày dữ liệu đầu", "CALCULATE(MIN(fct_demand_daily[date_day]), REMOVEFILTERS())", D, "0 Thời gian"),
    ("Ngày đầu kỳ", "MAX(MIN(dim_date[date_day]), [Ngày dữ liệu đầu])", D, "0 Thời gian"),
    ("Ngày cuối kỳ", "MIN(MAX(dim_date[date_day]), [Ngày dữ liệu cuối])", D, "0 Thời gian"),
    ("Số ngày trong kỳ", "VAR mn = [Ngày đầu kỳ] VAR mx = [Ngày cuối kỳ] RETURN IF(mx >= mn, DATEDIFF(mn, mx, DAY) + 1, 0)",
     N0, "0 Thời gian"),
    ("Kỳ đang xem", 'FORMAT([Ngày đầu kỳ], "dd/MM/yyyy") & " – " & FORMAT([Ngày cuối kỳ], "dd/MM/yyyy") '
     '& "  (" & [Số ngày trong kỳ] & " ngày)"', None, "0 Thời gian"),

    # ---- đơn hàng (theo ngày tạo đơn)
    ("Đơn tạo", "CALCULATE(COUNTROWS(fct_orders), fct_orders[is_deleted] = FALSE())", N0, "1 Đơn hàng"),
    ("Đơn mới", "CALCULATE([Đơn tạo], fct_orders[status_code] IN {54, 56, 57})", N0, "1 Đơn hàng"),
    ("Đơn ở kho", "CALCULATE([Đơn tạo], fct_orders[status_code] IN {42, 43})", N0, "1 Đơn hàng"),
    ("Đơn đang giao", "CALCULATE([Đơn tạo], fct_orders[status_code] = 59)", N0, "1 Đơn hàng"),
    ("Đơn thành công", 'CALCULATE([Đơn tạo], fct_orders[status_group] = "thanh_cong")', N0, "1 Đơn hàng"),
    ("Đơn hoàn", 'CALCULATE([Đơn tạo], fct_orders[status_group] = "hoan")', N0, "1 Đơn hàng"),
    ("Đơn huỷ", 'CALCULATE([Đơn tạo], fct_orders[status_group] = "huy")', N0, "1 Đơn hàng"),
    ("Đơn nhu cầu", 'CALCULATE([Đơn tạo], fct_orders[status_group] <> "huy")', N0, "1 Đơn hàng"),
    ("Đơn tính doanh thu", "CALCULATE(COUNTROWS(fct_orders), fct_orders[in_placed_revenue] = TRUE())", N0, "1 Đơn hàng"),
    ("Đơn kẹt", "CALCULATE([Đơn tạo], fct_orders[is_stuck] = TRUE())", N0, "1 Đơn hàng"),
    ("Đơn sỉ", "CALCULATE([Đơn tạo], fct_orders[is_wholesale] = TRUE())", N0, "1 Đơn hàng"),
    ("Đơn lỗi", 'CALCULATE(DISTINCTCOUNT(fct_order_issues[order_id]), fct_order_issues[severity] = "loi")', N0,
     "1 Đơn hàng"),
    ("Đơn lệch số liệu", 'CALCULATE(DISTINCTCOUNT(fct_order_issues[order_id]), fct_order_issues[severity] = "canh_bao")',
     N0, "1 Đơn hàng"),
    ("Tỉ lệ huỷ", "DIVIDE([Đơn huỷ], [Đơn tạo])", P1, "1 Đơn hàng"),
    ("Tỉ lệ hoàn", "DIVIDE([Đơn hoàn], [Đơn thành công] + [Đơn hoàn])", P1, "1 Đơn hàng"),
    ("Khách mới", "CALCULATE(COUNTROWS(fct_orders), fct_orders[is_first_order] = TRUE())", N0, "1 Đơn hàng"),

    # ---- doanh thu
    ("Doanh thu đặt", "CALCULATE(SUM(fct_orders[revenue_amount]), fct_orders[in_placed_revenue] = TRUE())", N0,
     "2 Doanh thu"),
    ("Doanh thu thực nhận", "CALCULATE(SUM(fct_orders[revenue_amount]), fct_orders[in_net_revenue] = TRUE())", N0,
     "2 Doanh thu"),
    ("Giá trị đơn TB", "DIVIDE([Doanh thu đặt], [Đơn tính doanh thu])", N0, "2 Doanh thu"),
    ("Lãi gộp (ước tính)", "CALCULATE(SUM(fct_orders[gross_profit]), fct_orders[in_net_revenue] = TRUE())", N0,
     "2 Doanh thu"),
    ("Phí sàn", "CALCULATE(SUM(fct_orders[platform_fee_amount]) + SUM(fct_orders[affiliate_fee_amount]), "
     "fct_orders[in_net_revenue] = TRUE())", N0, "2 Doanh thu"),
    ("Doanh thu đặt kỳ trước", "VAR mn = [Ngày đầu kỳ] VAR n = [Số ngày trong kỳ] RETURN "
     "CALCULATE([Doanh thu đặt], DATESBETWEEN(dim_date[date_day], mn - n, mn - 1))", N0, "2 Doanh thu"),
    ("Tăng trưởng doanh thu", "DIVIDE([Doanh thu đặt] - [Doanh thu đặt kỳ trước], [Doanh thu đặt kỳ trước])", P1,
     "2 Doanh thu"),
    ("Lợi nhuận đóng góp (tháng)", "SUM(mart_revenue_profit_monthly[contribution_profit])", N0, "2 Doanh thu"),

    # ---- sản phẩm
    ("Tổng SKU", "CALCULATE(COUNTROWS(dim_product), dim_product[is_internal] = FALSE())", N0, "3 Sản phẩm"),
    ("SKU lẻ", "CALCULATE([Tổng SKU], dim_product[is_combo] = FALSE())", N0, "3 Sản phẩm"),
    ("Số combo", "CALCULATE([Tổng SKU], dim_product[is_combo] = TRUE())", N0, "3 Sản phẩm"),
    ("SKU đang bán", "CALCULATE([Tổng SKU], dim_product[is_active] = TRUE())", N0, "3 Sản phẩm"),
    ("SKU hết hàng", "VAR d = [Ngày cuối kỳ] RETURN CALCULATE(COUNTROWS(fct_demand_daily), REMOVEFILTERS(dim_date), "
     "fct_demand_daily[date_day] = d, fct_demand_daily[is_stockout] = TRUE(), dim_product[is_active] = TRUE())",
     N0, "3 Sản phẩm"),
    ("SP thêm mới", "VAR mn = MIN(dim_date[date_day]) VAR mx = MAX(dim_date[date_day]) RETURN "
     "CALCULATE(COUNTROWS(dim_product), dim_product[is_internal] = FALSE(), dim_product[created_date] >= mn, "
     "dim_product[created_date] <= mx)", N0, "3 Sản phẩm"),
    ("SP sắp bán", 'CALCULATE(COUNTROWS(dim_product), dim_product[launch_status] = "sap_ban")', N0, "3 Sản phẩm"),
    ("SP mới ra mắt", 'CALCULATE(COUNTROWS(dim_product), dim_product[launch_status] = "moi_ra_mat")', N0, "3 Sản phẩm"),
    ("SP lỗi", 'CALCULATE(DISTINCTCOUNT(fct_product_issues[product_id]), fct_product_issues[severity] = "loi")', N0,
     "3 Sản phẩm"),
    ("SP thiếu thông tin", "DISTINCTCOUNT(fct_product_issues[product_id])", N0, "3 Sản phẩm"),
    ("Số lỗi khai báo", "COUNTROWS(fct_product_issues)", N0, "3 Sản phẩm"),
    ("SP bị thay đổi", "DISTINCTCOUNT(fct_product_changes[product_id])", N0, "3 Sản phẩm"),
    ("Lượt đổi giá", "CALCULATE(COUNTROWS(fct_product_changes), fct_product_changes[is_price_change] = TRUE())", N0,
     "3 Sản phẩm"),
    ("SKU hàng chết", 'CALCULATE(COUNTROWS(dim_product), dim_product[activity_status] = "hang_chet")', N0, "3 Sản phẩm"),

    # ---- phiếu kho & nhập hàng
    ("Số phiếu kho", "DISTINCTCOUNT(fct_inventory_movements[bill_id])", N0, "4 Phiếu kho"),
    ("Phiếu bán hàng", 'CALCULATE([Số phiếu kho], fct_inventory_movements[bill_doc_group] = "ban_hang")', N0, "4 Phiếu kho"),
    ("Phiếu nhập hoàn", 'CALCULATE([Số phiếu kho], fct_inventory_movements[bill_doc_group] = "nhap_hoan")', N0,
     "4 Phiếu kho"),
    ("Phiếu chuyển kho", 'CALCULATE([Số phiếu kho], fct_inventory_movements[bill_doc_group] = "chuyen_kho")', N0,
     "4 Phiếu kho"),
    ("Phiếu nhập NCC", 'CALCULATE([Số phiếu kho], fct_inventory_movements[bill_doc_group] = "nhap_ncc", '
     "fct_inventory_movements[is_opening_balance] = FALSE())", N0, "4 Phiếu kho"),
    ("Phiếu điều chỉnh / huỷ", 'CALCULATE([Số phiếu kho], fct_inventory_movements[bill_doc_group] = "xuat_huy") + '
     "CALCULATE([Số phiếu kho], fct_inventory_movements[is_opening_balance] = TRUE())", N0, "4 Phiếu kho"),
    ("SL xuất bán", 'CALCULATE(SUM(fct_inventory_movements[quantity]), fct_inventory_movements[bill_doc_group] = "ban_hang")',
     N0, "4 Phiếu kho"),
    ("SL nhập hoàn", 'CALCULATE(SUM(fct_inventory_movements[quantity]), fct_inventory_movements[bill_doc_group] = "nhap_hoan")',
     N0, "4 Phiếu kho"),
    ("Lượng hàng nhập (K07)", 'CALCULATE(SUM(fct_inventory_movements[quantity]), '
     'fct_inventory_movements[bill_doc_group] = "nhap_ncc", fct_inventory_movements[is_opening_balance] = FALSE())',
     N0, "4 Phiếu kho"),
    ("Hao hụt (K08)", 'CALCULATE(SUM(fct_inventory_movements[quantity]), fct_inventory_movements[bill_doc_group] = "xuat_huy")',
     N0, "4 Phiếu kho"),
    ("SL chuyển kho", 'CALCULATE(SUM(fct_inventory_movements[quantity]), fct_inventory_movements[bill_doc_group] = "chuyen_kho", '
     'fct_inventory_movements[direction] = "nhap")', N0, "4 Phiếu kho"),
    ("Đơn đặt NCC", "DISTINCTCOUNT(fct_purchase_orders[po_id])", N0, "4 Phiếu kho"),
    ("Đơn NCC đã về", 'CALCULATE(DISTINCTCOUNT(fct_purchase_orders[po_id]), fct_purchase_orders[status] = "Đã về")', N0,
     "4 Phiếu kho"),
    ("Đơn NCC đang về", "CALCULATE(DISTINCTCOUNT(fct_purchase_orders[po_id]), fct_purchase_orders[is_open] = TRUE())", N0,
     "4 Phiếu kho"),
    ("Đơn NCC quá hạn", "CALCULATE(DISTINCTCOUNT(fct_purchase_orders[po_id]), fct_purchase_orders[is_overdue] = TRUE())",
     N0, "4 Phiếu kho"),
    ("SL đặt NCC", "SUM(fct_purchase_orders[quantity])", N0, "4 Phiếu kho"),
    ("Tỉ lệ về trễ", 'DIVIDE(CALCULATE(COUNTROWS(fct_purchase_orders), fct_purchase_orders[is_late] = TRUE()), '
     'CALCULATE(COUNTROWS(fct_purchase_orders), fct_purchase_orders[status] = "Đã về"))', P1, "4 Phiếu kho"),
    ("Lead time kế hoạch TB", "AVERAGE(fct_purchase_orders[planned_lead_days])", N1, "4 Phiếu kho"),
    ("Lead time thực tế TB", "AVERAGE(fct_purchase_orders[actual_lead_days])", N1, "4 Phiếu kho"),
    ("Số ngày trễ TB", "AVERAGEX(FILTER(fct_purchase_orders, fct_purchase_orders[is_late]), fct_purchase_orders[delay_days])",
     N1, "4 Phiếu kho"),

    # ---- quảng cáo & marketing (Shopee)
    ("Chi phí QC", "SUM(fct_shopee_ads_daily[expense])", N0, "5 Quảng cáo"),
    ("Doanh số QC", "SUM(fct_shopee_ads_daily[broad_gmv])", N0, "5 Quảng cáo"),
    ("ROAS", "DIVIDE([Doanh số QC], [Chi phí QC])", N2, "5 Quảng cáo"),
    ("Hiển thị QC", "SUM(fct_shopee_ads_daily[impressions])", N0, "5 Quảng cáo"),
    ("Click QC", "SUM(fct_shopee_ads_daily[clicks])", N0, "5 Quảng cáo"),
    ("Đơn từ QC", "SUM(fct_shopee_ads_daily[broad_orders])", N0, "5 Quảng cáo"),
    ("CTR QC", "DIVIDE([Click QC], [Hiển thị QC])", "0.00%", "5 Quảng cáo"),
    ("CPC", "DIVIDE([Chi phí QC], [Click QC])", N0, "5 Quảng cáo"),
    ("Tỉ lệ ra đơn QC", "DIVIDE([Đơn từ QC], [Click QC])", "0.00%", "5 Quảng cáo"),
    ("QC / doanh thu Shopee", 'DIVIDE([Chi phí QC], CALCULATE([Doanh thu đặt], fct_orders[channel_code] = "shopee"))', P1,
     "5 Quảng cáo"),
    ("ROAS hoà vốn", 'VAR rev = CALCULATE([Doanh thu thực nhận], fct_orders[channel_code] = "shopee") '
     'VAR fee = DIVIDE(CALCULATE(SUM(fct_orders[platform_fee_amount]), fct_orders[channel_code] = "shopee", '
     "fct_orders[in_net_revenue] = TRUE()), rev) RETURN IF(NOT ISBLANK(rev), DIVIDE(1, 1 - fee - 0.25 - 0.05))", N2,
     "5 Quảng cáo"),
    ("Lượt hiển thị SP", "SUM(fct_shopee_listing_daily[impressions])", N0, "5 Quảng cáo"),
    ("Lượt click SP", "SUM(fct_shopee_listing_daily[clicks])", N0, "5 Quảng cáo"),
    ("Lượt khách (ngày)", "SUM(fct_shopee_listing_daily[visitors])", N0, "5 Quảng cáo"),
    ("SL thêm giỏ", "SUM(fct_shopee_listing_daily[add_to_cart_units])", N0, "5 Quảng cáo"),
    ("SL đặt trên Shopee", "SUM(fct_shopee_listing_daily[placed_units])", N0, "5 Quảng cáo"),
    ("SL xác nhận trên Shopee", "SUM(fct_shopee_listing_daily[confirmed_units])", N0, "5 Quảng cáo"),
    ("Doanh số listing", "SUM(fct_shopee_listing_daily[placed_sales])", N0, "5 Quảng cáo"),
    ("Tỉ lệ chuyển đổi", "DIVIDE(SUM(fct_shopee_listing_daily[placed_buyers]), [Lượt khách (ngày)])", "0.00%",
     "5 Quảng cáo"),
    ("CTR listing", "DIVIDE([Lượt click SP], [Lượt hiển thị SP])", "0.00%", "5 Quảng cáo"),

    # ---- đánh giá
    ("Số đánh giá", "COUNTROWS(fct_reviews)", N0, "6 Đánh giá"),
    ("Đánh giá xấu", "CALCULATE(COUNTROWS(fct_reviews), fct_reviews[is_bad] = TRUE())", N0, "6 Đánh giá"),
    ("Tỉ lệ đánh giá xấu", "DIVIDE([Đánh giá xấu], [Số đánh giá])", P1, "6 Đánh giá"),
    ("Sao TB", "AVERAGE(fct_reviews[rating_star])", N2, "6 Đánh giá"),
    ("Tỉ lệ có phản hồi", "DIVIDE(CALCULATE(COUNTROWS(fct_reviews), fct_reviews[has_reply] = TRUE()), [Số đánh giá])", P1,
     "6 Đánh giá"),
    ("Tỉ lệ đơn được đánh giá", 'DIVIDE([Số đánh giá], CALCULATE([Đơn thành công], fct_orders[channel_code] = "shopee"))',
     P1, "6 Đánh giá"),
    ("Chê: hàng lỗi / hư hỏng", "CALCULATE(COUNTROWS(fct_reviews), fct_reviews[reason_hang_loi] = TRUE())", N0, "6 Đánh giá"),
    ("Chê: chất lượng kém", "CALCULATE(COUNTROWS(fct_reviews), fct_reviews[reason_chat_luong] = TRUE())", N0, "6 Đánh giá"),
    ("Chê: không như mô tả", "CALCULATE(COUNTROWS(fct_reviews), fct_reviews[reason_khong_nhu_mo_ta] = TRUE())", N0,
     "6 Đánh giá"),
    ("Chê: giao hàng chậm", "CALCULATE(COUNTROWS(fct_reviews), fct_reviews[reason_giao_cham] = TRUE())", N0, "6 Đánh giá"),

    # ---- tốc độ bán (theo dòng đơn: tách được theo combo)
    ("SL nhu cầu", 'CALCULATE(SUM(fct_order_lines[quantity]), fct_order_lines[status_group] <> "huy", '
     "fct_order_lines[is_deleted] = FALSE(), fct_order_lines[is_gift] = FALSE())", N0, "7 Tốc độ bán"),
    ("SL qua combo", "CALCULATE([SL nhu cầu], fct_order_lines[is_from_combo] = TRUE())", N0, "7 Tốc độ bán"),
    ("% bán qua combo", "DIVIDE([SL qua combo], [SL nhu cầu])", P1, "7 Tốc độ bán"),
    ("SL bán / ngày", "DIVIDE([SL nhu cầu], [Số ngày trong kỳ])", N2, "7 Tốc độ bán"),
    ("SL nhu cầu kỳ trước", "VAR mn = [Ngày đầu kỳ] VAR n = [Số ngày trong kỳ] RETURN "
     "CALCULATE([SL nhu cầu], DATESBETWEEN(dim_date[date_day], mn - n, mn - 1))", N0, "7 Tốc độ bán"),
    ("Tăng trưởng SL", "DIVIDE([SL nhu cầu] - [SL nhu cầu kỳ trước], [SL nhu cầu kỳ trước])", P1, "7 Tốc độ bán"),
    ("Doanh thu SKU", "CALCULATE(SUM(fct_order_lines[revenue_amount]), fct_order_lines[in_placed_revenue] = TRUE())", N0,
     "7 Tốc độ bán"),
    ("TB 10 ngày (K03)", "VAR d = [Ngày dữ liệu cuối] RETURN DIVIDE(CALCULATE(SUM(fct_demand_daily[demand_units]), "
     "REMOVEFILTERS(dim_date), fct_demand_daily[date_day] > d - 10, fct_demand_daily[date_day] <= d), 10)", N2,
     "7 Tốc độ bán"),
    ("TB 10 ngày (cây)", "IF(ISINSCOPE(dim_combo[combo_name]) || ISBLANK([SL nhu cầu]), BLANK(), [TB 10 ngày (K03)])", N2, "7 Tốc độ bán"),
    ("Tồn hiện tại (cây)", "IF(ISINSCOPE(dim_combo[combo_name]) || ISBLANK([SL nhu cầu]), BLANK(), [Tồn hiện tại])", N0, "7 Tốc độ bán"),
    ("Số ngày còn bán (cây)", "IF(ISINSCOPE(dim_combo[combo_name]) || ISBLANK([SL nhu cầu]), BLANK(), [Số ngày còn bán (K04)])", N0,
     "7 Tốc độ bán"),
    ("Tồn hiện tại", "VAR d = [Ngày dữ liệu cuối] RETURN CALCULATE(SUM(fct_demand_daily[sellable_qty]), "
     "REMOVEFILTERS(dim_date), fct_demand_daily[date_day] = d)", N0, "7 Tốc độ bán"),
    ("Số ngày còn bán (K04)", "DIVIDE([Tồn hiện tại], [TB 10 ngày (K03)])", N0, "7 Tốc độ bán"),
    ("Nhu cầu theo ngày", "SUM(fct_demand_daily[demand_units])", N0, "7 Tốc độ bán"),
    ("Ngày hết hàng trong kỳ", "CALCULATE(COUNTROWS(fct_demand_daily), fct_demand_daily[is_stockout] = TRUE())", N0,
     "7 Tốc độ bán"),

    # ---- dự báo tồn kho (bảng dự phóng; mặc định phương pháp học máy nếu chưa chọn)
    ("Số SKU (dự phóng)", _ML + "CALCULATE(COUNTROWS(mart_inventory_projection), dim_method[method] = m)", N0,
     "8 Dự báo tồn kho"),
    ("Còn bán (ngày)", _ML + "CALCULATE(SUM(mart_inventory_projection[days_left]), dim_method[method] = m)", N0,
     "8 Dự báo tồn kho"),
    ("Thiếu trước khi hàng về", _ML + "CALCULATE(SUM(mart_inventory_projection[shortage_before_po]), dim_method[method] = m)",
     N0, "8 Dự báo tồn kho"),
    ("SKU hết hàng (dự báo)", _ML + 'CALCULATE(COUNTROWS(mart_inventory_projection), '
     'mart_inventory_projection[alert] = "het_hang", dim_method[method] = m)', N0, "8 Dự báo tồn kho"),
    ("SKU đặt hàng ngay", _ML + 'CALCULATE(COUNTROWS(mart_inventory_projection), '
     'mart_inventory_projection[alert] = "dat_hang_ngay", dim_method[method] = m)', N0, "8 Dự báo tồn kho"),
    ("SKU sắp cần đặt", _ML + 'CALCULATE(COUNTROWS(mart_inventory_projection), '
     'mart_inventory_projection[alert] = "sap_dat_hang", dim_method[method] = m)', N0, "8 Dự báo tồn kho"),
    ("SKU tồn nhiều", _ML + 'CALCULATE(COUNTROWS(mart_inventory_projection), '
     'mart_inventory_projection[alert] = "ton_nhieu", dim_method[method] = m)', N0, "8 Dự báo tồn kho"),
    ("SKU thiếu trước khi hàng về", _ML + "CALCULATE(COUNTROWS(mart_inventory_projection), "
     "mart_inventory_projection[shortage_before_po] > 0, dim_method[method] = m)", N0, "8 Dự báo tồn kho"),
    ("SL đề xuất nhập", _ML + "CALCULATE(SUM(mart_inventory_projection[suggest_order_qty]), dim_method[method] = m)", N0,
     "8 Dự báo tồn kho"),
    ("Nhu cầu dự báo 30 ngày", _ML + "CALCULATE(SUM(mart_inventory_projection[demand_30d]), dim_method[method] = m)", N0,
     "8 Dự báo tồn kho"),
    ("Tồn dự phóng", _ML + "CALCULATE(SUM(mart_inventory_projection_daily[projected_stock]), dim_method[method] = m)", N0,
     "8 Dự báo tồn kho"),
    ("Tồn dự phóng (không tính hàng về)", _ML + "CALCULATE(SUM(mart_inventory_projection_daily[projected_stock_no_po]), "
     "dim_method[method] = m)", N0, "8 Dự báo tồn kho"),
    ("Hàng NCC về", _ML + "CALCULATE(SUM(mart_inventory_projection_daily[incoming_units]), dim_method[method] = m)", N0,
     "8 Dự báo tồn kho"),
    ("Tồn thực tế (90 ngày)", "VAR d = [Ngày dữ liệu cuối] VAR cur = MAX(dim_date[date_day]) RETURN "
     "IF(cur > d - 90 && cur <= d, SUM(fct_demand_daily[sellable_qty]))", N0, "8 Dự báo tồn kho"),

    # ---- dự báo nhu cầu
    ("Nhu cầu thực tế (90 ngày)", "VAR d = [Ngày dữ liệu cuối] VAR cur = MAX(dim_date[date_day]) RETURN "
     "IF(cur > d - 90 && cur <= d, SUM(fct_demand_daily[demand_units]))", N0, "9 Dự báo nhu cầu"),
    ("Dự báo: trung bình 10 ngày", 'CALCULATE(SUM(mart_inventory_projection_daily[forecast_units]), dim_method[method] = "tb10")',
     N1, "9 Dự báo nhu cầu"),
    ("Dự báo: trung vị 10 ngày", 'CALCULATE(SUM(mart_inventory_projection_daily[forecast_units]), dim_method[method] = "tv10")',
     N1, "9 Dự báo nhu cầu"),
    ("Dự báo: học máy", 'CALCULATE(SUM(mart_inventory_projection_daily[forecast_units]), dim_method[method] = "ml_gbm")',
     N1, "9 Dự báo nhu cầu"),
    ("Backtest: thực tế", 'CALCULATE(SUM(ml_forecast_backtest_daily[actual_units]), dim_method[method] = "tb10")', N0,
     "9 Dự báo nhu cầu"),
    ("Backtest: trung bình 10 ngày", 'CALCULATE(SUM(ml_forecast_backtest_daily[forecast_units]), dim_method[method] = "tb10")',
     N1, "9 Dự báo nhu cầu"),
    ("Backtest: trung vị 10 ngày", 'CALCULATE(SUM(ml_forecast_backtest_daily[forecast_units]), dim_method[method] = "tv10")',
     N1, "9 Dự báo nhu cầu"),
    ("Backtest: học máy", 'CALCULATE(SUM(ml_forecast_backtest_daily[forecast_units]), dim_method[method] = "ml_gbm")', N1,
     "9 Dự báo nhu cầu"),
    ("WAPE ngày", 'DIVIDE(CALCULATE(MAX(mart_forecast_accuracy[wape_daily_pct]), mart_forecast_accuracy[category_name] = '
     '"Tất cả"), 100)', P1, "9 Dự báo nhu cầu"),
    ("WAPE 30 ngày", 'DIVIDE(CALCULATE(MAX(mart_forecast_accuracy[wape_30d_pct]), mart_forecast_accuracy[category_name] = '
     '"Tất cả"), 100)', P1, "9 Dự báo nhu cầu"),
    ("WAPE 30 ngày (theo nhóm)", "DIVIDE(MAX(mart_forecast_accuracy[wape_30d_pct]), 100)", P1, "9 Dự báo nhu cầu"),
    ("Bias 30 ngày", 'DIVIDE(CALCULATE(MAX(mart_forecast_accuracy[bias_30d_pct]), mart_forecast_accuracy[category_name] = '
     '"Tất cả"), 100)', P1, "9 Dự báo nhu cầu"),
    ("Tỉ lệ thắng", 'DIVIDE(CALCULATE(MAX(mart_forecast_accuracy[win_rate_pct]), mart_forecast_accuracy[category_name] = '
     '"Tất cả"), 100)', P1, "9 Dự báo nhu cầu"),
    ("ML giảm sai số so với TB10", 'VAR ml = CALCULATE([WAPE 30 ngày], dim_method[method] = "ml_gbm") '
     'VAR tb = CALCULATE([WAPE 30 ngày], dim_method[method] = "tb10") RETURN DIVIDE(tb - ml, tb)', P1, "9 Dự báo nhu cầu"),
    ("Phương pháp tốt nhất", "VAR b = MAXX(TOPN(1, ml_model_runs, ml_model_runs[created_at], DESC), "
     'ml_model_runs[best_method]) RETURN SWITCH(b, "ml_gbm", "Học máy", "rf", "Random Forest", "ridge", "Hồi quy Ridge", "hw", "Holt-Winters", "tb10", "Trung bình 10 ngày", '
     '"tv10", "Trung vị 10 ngày", "Chưa chạy mô hình")', None, "9 Dự báo nhu cầu"),
    ("Tầm quan trọng", "SUM(ml_feature_importance[importance])", "0.000", "9 Dự báo nhu cầu"),

    # ---- 1 sản phẩm: vòng đời và đề xuất
    ("Nhu cầu / ngày (tháng)", "DIVIDE(SUM(mart_product_lifecycle_monthly[demand_units]), "
     "SUM(mart_product_lifecycle_monthly[days_in_data]))", N2, "10 Sản phẩm"),
    ("SL nhu cầu (tháng)", "SUM(mart_product_lifecycle_monthly[demand_units])", N0, "10 Sản phẩm"),
    ("SL qua combo (tháng)", "SUM(mart_product_lifecycle_monthly[demand_units_via_combo])", N0, "10 Sản phẩm"),
    ("SL bán lẻ (tháng)", "[SL nhu cầu (tháng)] - [SL qua combo (tháng)]", N0, "10 Sản phẩm"),
    ("Doanh thu thực nhận (tháng)", "SUM(mart_product_lifecycle_monthly[revenue_net])", N0, "10 Sản phẩm"),
    ("Lãi gộp (tháng)", "SUM(mart_product_lifecycle_monthly[gross_profit_net])", N0, "10 Sản phẩm"),
    ("Giá bán lẻ TB (tháng)", "AVERAGE(mart_product_lifecycle_monthly[avg_retail_price])", N0, "10 Sản phẩm"),
    ("Tỉ lệ đánh giá xấu (tháng)", "DIVIDE(SUM(mart_product_lifecycle_monthly[bad_reviews]), "
     "SUM(mart_product_lifecycle_monthly[reviews]))", P1, "10 Sản phẩm"),
    ("Chi phí QC (tháng)", "SUM(mart_product_lifecycle_monthly[ads_expense])", N0, "10 Sản phẩm"),
    ("Ngày hết hàng (tháng)", "SUM(mart_product_lifecycle_monthly[stockout_days])", N0, "10 Sản phẩm"),
    ("Đề xuất", "SELECTEDVALUE(mart_product_scorecard[Đề xuất], \"Chọn 1 sản phẩm\")", None, "10 Sản phẩm"),
    ("Lý do đề xuất", "SELECTEDVALUE(mart_product_scorecard[reasons])", None, "10 Sản phẩm"),
    ("Giai đoạn hiện tại", "SELECTEDVALUE(mart_product_scorecard[Giai đoạn vòng đời])", None, "10 Sản phẩm"),
    ("Số tháng trên sàn", "SELECTEDVALUE(mart_product_scorecard[month_on_market])", N0, "10 Sản phẩm"),
    ("Doanh thu 90 ngày", "SUM(mart_product_scorecard[revenue_net_90d])", N0, "10 Sản phẩm"),
    ("Tăng trưởng 90 ngày", "DIVIDE(SELECTEDVALUE(mart_product_scorecard[growth_90d_pct]), 100)", P1, "10 Sản phẩm"),
    ("Biên lãi gộp 90 ngày", "DIVIDE(SELECTEDVALUE(mart_product_scorecard[gross_margin_90d_pct]), 100)", P1, "10 Sản phẩm"),
    ("Đánh giá xấu 90 ngày", "DIVIDE(SELECTEDVALUE(mart_product_scorecard[bad_review_90d_pct]), 100)", P1, "10 Sản phẩm"),
    ("ROAS 90 ngày", "SELECTEDVALUE(mart_product_scorecard[roas_90d])", N2, "10 Sản phẩm"),
    ("Còn bán được (ngày, ML)", "SELECTEDVALUE(mart_product_scorecard[days_left_ml])", N0, "10 Sản phẩm"),
    ("SL nên nhập (ML)", "SUM(mart_product_scorecard[suggest_order_qty])", N0, "10 Sản phẩm"),
    ("SP nên nhập thêm", 'CALCULATE(COUNTROWS(mart_product_scorecard), mart_product_scorecard[recommendation] = "nhap_them")',
     N0, "10 Sản phẩm"),
    ("SP cân nhắc ngừng bán", 'CALCULATE(COUNTROWS(mart_product_scorecard), '
     'mart_product_scorecard[recommendation] IN {"ngung_ban", "xa_hang"})', N0, "10 Sản phẩm"),
    # ---- 11 Đa kênh
    ("Tỉ trọng doanh thu", "DIVIDE([Doanh thu đặt], CALCULATE([Doanh thu đặt], REMOVEFILTERS(dim_shop), "
     "REMOVEFILTERS(dim_channel)))", P1, "11 Đa kênh"),
    ("Tỉ trọng Shopee", 'CALCULATE([Tỉ trọng doanh thu], dim_shop[channel_code] = "shopee")', P1, "11 Đa kênh"),
    ("Tỉ trọng TikTok", 'CALCULATE([Tỉ trọng doanh thu], dim_shop[channel_code] = "tiktok")', P1, "11 Đa kênh"),
    ("Tỉ trọng Admin / sỉ", 'CALCULATE([Tỉ trọng doanh thu], dim_shop[channel_code] = "admin")', P1, "11 Đa kênh"),
    ("Biên lãi gộp", "DIVIDE([Lãi gộp (ước tính)], [Doanh thu thực nhận])", P1, "11 Đa kênh"),
    ("Phí sàn / doanh thu", "DIVIDE([Phí sàn], [Doanh thu thực nhận])", P1, "11 Đa kênh"),
    ("Tỉ lệ huỷ (kênh)", "IF(ISBLANK(CALCULATE(COUNTROWS(fct_orders), fct_orders[is_deleted] = FALSE())), BLANK(), "
     "[Tỉ lệ huỷ])", P1, "11 Đa kênh"),
    ("Tỉ lệ hoàn (kênh)", "IF(ISBLANK(CALCULATE(COUNTROWS(fct_orders), fct_orders[is_deleted] = FALSE())), BLANK(), "
     "[Tỉ lệ hoàn])", P1, "11 Đa kênh"),
    ("Giá trị đơn TB (sàn)", 'CALCULATE(DIVIDE(SUM(fct_orders[revenue_amount]), COUNTROWS(fct_orders)), '
     'fct_orders[in_placed_revenue] = TRUE(), dim_shop[channel_code] IN {"shopee", "tiktok"})', N0, "11 Đa kênh"),
    ("SL / đơn", "DIVIDE(CALCULATE(SUM(fct_orders[item_qty]), fct_orders[in_placed_revenue] = TRUE()), "
     "[Đơn tính doanh thu])", N2, "11 Đa kênh"),

    # ---- 12 Khách hàng (fct_orders theo kỳ; RFM / cohort là ảnh chụp tại ngày dữ liệu cuối)
    ("Khách mua", "CALCULATE(DISTINCTCOUNT(fct_orders[customer_key]), fct_orders[in_placed_revenue] = TRUE())", N0,
     "12 Khách hàng"),
    ("Khách quay lại", "MAX([Khách mua] - [Khách mới], 0)", N0, "12 Khách hàng"),
    ("Tỉ lệ khách quay lại", "DIVIDE([Khách quay lại], [Khách mua])", P1, "12 Khách hàng"),
    ("Doanh thu đơn mua lại", "CALCULATE([Doanh thu đặt], fct_orders[is_first_order] = FALSE())", N0, "12 Khách hàng"),
    ("Tỉ trọng DT mua lại", "DIVIDE([Doanh thu đơn mua lại], [Doanh thu đặt])", P1, "12 Khách hàng"),
    ("Đơn / khách", "DIVIDE([Đơn tính doanh thu], [Khách mua])", N2, "12 Khách hàng"),
    ("Tổng khách (RFM)", "COUNTROWS(mart_customer_rfm)", N0, "12 Khách hàng"),
    ("Số khách", "COUNTROWS(mart_customer_rfm)", N0, "12 Khách hàng"),
    ("Tỉ lệ khách mua ≥ 2 lần", "DIVIDE(CALCULATE(COUNTROWS(mart_customer_rfm), mart_customer_rfm[is_repeat] = TRUE()), "
     "COUNTROWS(mart_customer_rfm))", P1, "12 Khách hàng"),
    ("Doanh thu / khách (trọn đời)", "AVERAGE(mart_customer_rfm[revenue])", N0, "12 Khách hàng"),
    ("Tỉ trọng khách", "DIVIDE(COUNTROWS(mart_customer_rfm), CALCULATE(COUNTROWS(mart_customer_rfm), "
     "REMOVEFILTERS(mart_customer_rfm)))", P1, "12 Khách hàng"),
    ("Tỉ trọng doanh thu khách", "DIVIDE(SUM(mart_customer_rfm[revenue]), CALCULATE(SUM(mart_customer_rfm[revenue]), "
     "REMOVEFILTERS(mart_customer_rfm)))", P1, "12 Khách hàng"),
    ("Số ngày từ lần mua cuối (TB)", "AVERAGE(mart_customer_rfm[recency_days])", N0, "12 Khách hàng"),
    ("Số đơn TB / khách", "AVERAGE(mart_customer_rfm[orders])", N2, "12 Khách hàng"),
    ("Giữ chân %", "VAR ms = MAX(mart_customer_cohort_monthly[months_since]) RETURN IF(ms > 12, BLANK(), "
     "DIVIDE(SUM(mart_customer_cohort_monthly[active_customers]), "
     "CALCULATE(SUM(mart_customer_cohort_monthly[active_customers]), mart_customer_cohort_monthly[months_since] = 0)))",
     P1, "12 Khách hàng"),
    ("Giữ chân % (bảng)", "IF(MAX(mart_customer_cohort_monthly[months_since]) = 0, BLANK(), [Giữ chân %])", P1,
     "12 Khách hàng"),
    ("Giữ chân tháng 1", "CALCULATE([Giữ chân %], mart_customer_cohort_monthly[months_since] = 1)", P1, "12 Khách hàng"),
    ("Giữ chân tháng 3", "CALCULATE([Giữ chân %], mart_customer_cohort_monthly[months_since] = 3)", P1, "12 Khách hàng"),

    # ---- 13 Lãi lỗ (theo tháng: tháng được tính khi ngày 1 của tháng nằm trong khoảng ngày)
    ("Số tiền P&L", "SUM(mart_pnl_steps[amount])", N0, "13 Lãi lỗ"),
    ("P&L doanh thu", "CALCULATE(SUM(mart_pnl_steps[amount]), mart_pnl_steps[step_order] = 1)", N0, "13 Lãi lỗ"),
    ("P&L giá vốn", "-CALCULATE(SUM(mart_pnl_steps[amount]), mart_pnl_steps[step_order] = 2)", N0, "13 Lãi lỗ"),
    ("P&L phí sàn & affiliate", "-CALCULATE(SUM(mart_pnl_steps[amount]), mart_pnl_steps[step_order] IN {3, 4})", N0,
     "13 Lãi lỗ"),
    ("P&L quảng cáo", "-CALCULATE(SUM(mart_pnl_steps[amount]), mart_pnl_steps[step_order] = 5)", N0, "13 Lãi lỗ"),
    ("P&L chi phí khác", "-CALCULATE(SUM(mart_pnl_steps[amount]), mart_pnl_steps[step_order] = 6)", N0, "13 Lãi lỗ"),
    ("P&L lãi đóng góp", "SUM(mart_pnl_steps[amount])", N0, "13 Lãi lỗ"),
    ("Biên lãi đóng góp", "DIVIDE([P&L lãi đóng góp], [P&L doanh thu])", P1, "13 Lãi lỗ"),
    ("Biên lãi gộp (P&L)", "DIVIDE([P&L doanh thu] - [P&L giá vốn], [P&L doanh thu])", P1, "13 Lãi lỗ"),
    ("Phí sàn / DT (P&L)", "DIVIDE([P&L phí sàn & affiliate], [P&L doanh thu])", P1, "13 Lãi lỗ"),
    ("Quảng cáo / DT (P&L)", "DIVIDE([P&L quảng cáo], [P&L doanh thu])", P1, "13 Lãi lỗ"),
    ("Số tháng P&L", "DISTINCTCOUNT(mart_pnl_steps[report_month])", N0, "13 Lãi lỗ"),

    # ---- 14 Sức khoẻ pipeline. "(gần nhất)" = lần chạy mới nhất trong vùng đang chọn (mặc định: mới nhất)
    ("Số lần chạy", "COUNTROWS(dim_run)", N0, "14 Pipeline"),
    ("Lần chạy gần nhất", 'FORMAT(MAX(dim_run[run_start]) + TIME(7, 0, 0), "dd/MM/yyyy HH:mm")', None, "14 Pipeline"),
    ("Thời gian chạy (phút)", "DIVIDE(DATEDIFF(MIN(ops_task_runs[started_at]), MAX(ops_task_runs[ended_at]), SECOND), 60)",
     N1, "14 Pipeline"),
    ("Thời gian chạy gần nhất (phút)", "CALCULATE([Thời gian chạy (phút)], TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))", N1, "14 Pipeline"),
    ("Tổng thời gian task (phút)", "DIVIDE(SUM(ops_task_runs[duration_s]), 60)", N1, "14 Pipeline"),
    ("Task thành công (gần nhất)", 'CALCULATE(DIVIDE(CALCULATE(COUNTROWS(ops_task_runs), ops_task_runs[state] = "success"), '
     'COUNTROWS(ops_task_runs)), TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))', P1, "14 Pipeline"),
    ("Số nút dbt (gần nhất)", "CALCULATE(COUNTROWS(ops_dbt_results), TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))", N0, "14 Pipeline"),
    ("Model dbt (gần nhất)", 'CALCULATE(COUNTROWS(ops_dbt_results), ops_dbt_results[resource_type] = "model", TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))', N0,
     "14 Pipeline"),
    ("Test dbt (gần nhất)", 'CALCULATE(COUNTROWS(ops_dbt_results), ops_dbt_results[resource_type] = "test", TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))', N0,
     "14 Pipeline"),
    ("Test đạt %", 'CALCULATE(DIVIDE(CALCULATE(COUNTROWS(ops_dbt_results), ops_dbt_results[status] = "pass"), '
     'CALCULATE(COUNTROWS(ops_dbt_results), ops_dbt_results[resource_type] = "test")), TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))', P1, "14 Pipeline"),
    ("Test cảnh báo", 'CALCULATE(COUNTROWS(ops_dbt_results), ops_dbt_results[status] = "warn", TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))', N0, "14 Pipeline"),
    ("Test lỗi", 'CALCULATE(COUNTROWS(ops_dbt_results), ops_dbt_results[status] IN {"error", "fail"}, TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))', N0,
     "14 Pipeline"),
    ("Thời gian dbt (giây)", "SUM(ops_dbt_results[execution_time_s])", N1, "14 Pipeline"),
    ("Thời gian dbt gần nhất (giây)", "CALCULATE(SUM(ops_dbt_results[execution_time_s]), TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))", N1, "14 Pipeline"),
    ("Dòng ghi (dbt, gần nhất)", "CALCULATE(SUM(ops_dbt_results[rows_affected]), TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))", N0, "14 Pipeline"),
    ("Dung lượng (MB)", "DIVIDE(SUM(ops_storage[total_bytes]), 1048576)", N1, "14 Pipeline"),
    ("Dung lượng gần nhất (MB)", "CALCULATE([Dung lượng (MB)], TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))", N1, "14 Pipeline"),
    ("Số file gần nhất", "CALCULATE(SUM(ops_storage[objects]), TOPN(1, VALUES(dim_run[run_id]), CALCULATE(MIN(dim_run[run_start])), DESC))", N0, "14 Pipeline"),
    ("Số bảng", "COUNTROWS(ops_table_inventory)", N0, "14 Pipeline"),
    ("Số dòng", "SUM(ops_table_inventory[row_count])", N0, "14 Pipeline"),
    ("Số dòng Gold", 'CALCULATE(SUM(ops_table_inventory[row_count]), ops_table_inventory[layer] = "4. Gold")', N0,
     "14 Pipeline"),
    # ---- 15–18 Học máy (giai đoạn 10)
    ('Giá trị chỉ số', 'SUM(ml_model_metrics[value])', '#,0.000', '15 Học máy'),
    ('Chỉ số chính', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[is_primary_metric] = TRUE())', '#,0.000', '15 Học máy'),
    ('Chỉ số chính (mọi bài toán)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[is_primary_metric] = TRUE(), REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Số bài toán ML', 'CALCULATE(DISTINCTCOUNT(ml_model_metrics[task]), REMOVEFILTERS(dim_ml_task))', '#,0', '15 Học máy'),
    ('Số mô hình so sánh', 'CALCULATE(COUNTROWS(SUMMARIZE(ml_model_metrics, ml_model_metrics[task], ml_model_metrics[model])), REMOVEFILTERS(dim_ml_task))', '#,0', '15 Học máy'),
    ('Mô hình tốt nhất', 'CALCULATE(CONCATENATEX(VALUES(ml_model_metrics[model_name]), ml_model_metrics[model_name], ", "), ml_model_metrics[is_best_model] = TRUE())', None, '15 Học máy'),
    ('Tầm quan trọng (ML)', 'SUM(ml_model_feature_importance[importance])', '#,0.000', '15 Học máy'),
    ('WAPE 30 ngày (M6)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m6", ml_model_metrics[metric] = "wape_30d", REMOVEFILTERS(dim_ml_task))', '0.0%', '15 Học máy'),
    ('WAPE ngày (M6)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m6", ml_model_metrics[metric] = "wape_daily", REMOVEFILTERS(dim_ml_task))', '0.0%', '15 Học máy'),
    ('Bias 30 ngày (M6)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m6", ml_model_metrics[metric] = "bias_30d", REMOVEFILTERS(dim_ml_task))', '0.0%', '15 Học máy'),
    ('Chỉ số M1', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m1", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M1', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m1", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Chỉ số M2', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m2", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M2', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m2", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Chỉ số M3', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m3", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M3', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m3", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Chỉ số M4', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m4", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M4', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m4", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Chỉ số M5', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m5", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M5', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m5", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Chỉ số M7', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m7", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M7', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m7", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Chỉ số M8', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m8", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M8', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m8", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Chỉ số M9', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m9", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('Quan trọng M9', 'CALCULATE(SUM(ml_model_feature_importance[importance]), ml_model_feature_importance[task] = "m9", REMOVEFILTERS(dim_ml_task))', '#,0.000', '15 Học máy'),
    ('M1 PR-AUC (tốt nhất)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m1", ml_model_metrics[metric] = "pr_auc", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.000', '16 ML đơn & khách'),
    ('M1 ROC-AUC (tốt nhất)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m1", ml_model_metrics[metric] = "roc_auc", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.000', '16 ML đơn & khách'),
    ('M1 Lift top 10%', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m1", ml_model_metrics[metric] = "lift_top10", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.00', '16 ML đơn & khách'),
    ('M1 Tỉ lệ nền', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m1", ml_model_metrics[metric] = "base_rate", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.0%', '16 ML đơn & khách'),
    ('ROC M1', 'CALCULATE(AVERAGE(ml_model_curves[y]), ml_model_curves[task] = "m1", ml_model_curves[curve] = "roc", REMOVEFILTERS(dim_ml_task))', '0.000', '16 ML đơn & khách'),
    ('Đoán ngẫu nhiên', 'MAX(ml_model_curves[x])', '0.000', '16 ML đơn & khách'),
    ('Tỉ lệ huỷ/hoàn thực tế', 'DIVIDE(SUM(ml_m1_risk_deciles[failed]), SUM(ml_m1_risk_deciles[orders]))', '0.0%', '16 ML đơn & khách'),
    ('Tỉ lệ huỷ/hoàn TB', 'CALCULATE(DIVIDE(SUM(ml_m1_risk_deciles[failed]), SUM(ml_m1_risk_deciles[orders])), REMOVEFILTERS(ml_m1_risk_deciles))', '0.0%', '16 ML đơn & khách'),
    ('Đơn đang chờ', 'COUNTROWS(ml_m1_open_orders)', '#,0', '16 ML đơn & khách'),
    ('Đơn rủi ro rất cao', 'CALCULATE(COUNTROWS(ml_m1_open_orders), ml_m1_open_orders[risk_level] = "1. Rất cao")', '#,0', '16 ML đơn & khách'),
    ('Điểm rủi ro', 'AVERAGE(ml_m1_open_orders[risk_score])', '0.0%', '16 ML đơn & khách'),
    ('Inertia (M2)', 'CALCULATE(AVERAGE(ml_model_curves[y]), ml_model_curves[task] = "m2", ml_model_curves[curve] = "elbow_inertia", REMOVEFILTERS(dim_ml_task))', '#,0', '16 ML đơn & khách'),
    ('Silhouette (M2)', 'CALCULATE(AVERAGE(ml_model_curves[y]), ml_model_curves[task] = "m2", ml_model_curves[curve] = "silhouette", REMOVEFILTERS(dim_ml_task))', '0.000', '16 ML đơn & khách'),
    ('Số cụm K (M2)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m2", ml_model_metrics[metric] = "k", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '#,0', '16 ML đơn & khách'),
    ('Silhouette tốt nhất (M2)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m2", ml_model_metrics[metric] = "silhouette", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.000', '16 ML đơn & khách'),
    ('Khách (M2)', 'SUM(ml_m2_cluster_vs_rfm[customers])', '#,0', '16 ML đơn & khách'),
    ('M3 PR-AUC (tốt nhất)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m3", ml_model_metrics[metric] = "pr_auc", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.000', '16 ML đơn & khách'),
    ('M3 Lift top 10%', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m3", ml_model_metrics[metric] = "lift_top10", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.00', '16 ML đơn & khách'),
    ('Tỉ lệ mua lại theo decile (M3)', 'CALCULATE(AVERAGE(ml_model_curves[y]), ml_model_curves[task] = "m3", ml_model_curves[curve] = "decile_rate", REMOVEFILTERS(dim_ml_task))', '0.0%', '16 ML đơn & khách'),
    ('Tỉ lệ huỷ/hoàn theo decile (M1)', 'CALCULATE(AVERAGE(ml_model_curves[y]), ml_model_curves[task] = "m1", ml_model_curves[curve] = "decile_rate", REMOVEFILTERS(dim_ml_task))', '0.0%', '16 ML đơn & khách'),
    ('Khách dự kiến mua lại', 'SUM(ml_m3_score_summary[expected_buyers])', '#,0', '16 ML đơn & khách'),
    ('Khách được chấm', 'SUM(ml_m3_score_summary[customers])', '#,0', '16 ML đơn & khách'),
    ('Xác suất mua lại TB', 'DIVIDE([Khách dự kiến mua lại], [Khách được chấm])', '0.0%', '16 ML đơn & khách'),
    ('M4 F1 xấu (tốt nhất)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m4", ml_model_metrics[metric] = "f1_bad", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.000', '17 ML đánh giá & combo'),
    ('Đánh giá lệch sao', 'COUNTROWS(ml_m4_flagged_reviews)', '#,0', '17 ML đánh giá & combo'),
    ('Sao cao nhưng chê', 'CALCULATE(COUNTROWS(ml_m4_flagged_reviews), ml_m4_flagged_reviews[flag] = "Sao cao nhưng nội dung chê")', '#,0', '17 ML đánh giá & combo'),
    ('Trọng số chê', 'CALCULATE(SUM(ml_m4_top_terms[weight]), ml_m4_top_terms[polarity] = "Chê")', '0.00', '17 ML đánh giá & combo'),
    ('Trọng số khen', '-CALCULATE(SUM(ml_m4_top_terms[weight]), ml_m4_top_terms[polarity] = "Khen")', '0.00', '17 ML đánh giá & combo'),
    ('Xác suất chê', 'AVERAGE(ml_m4_flagged_reviews[prob_bad])', '0.0%', '17 ML đánh giá & combo'),
    ('Số luật mua kèm', 'COUNTROWS(ml_m5_rules)', '#,0', '17 ML đánh giá & combo'),
    ('Gợi ý combo mới', 'CALCULATE(COUNTROWS(ml_m5_rules), ml_m5_rules[suggest_new_combo] = TRUE())', '#,0', '17 ML đánh giá & combo'),
    ('Confidence (kiểm tra) TB', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m5", ml_model_metrics[metric] = "confidence_tb_kiem_tra", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.0%', '17 ML đánh giá & combo'),
    ('Lift TB', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m5", ml_model_metrics[metric] = "lift_tb", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.00', '17 ML đánh giá & combo'),
    ('Lift', 'AVERAGE(ml_m5_rules[lift])', '0.00', '17 ML đánh giá & combo'),
    ('Confidence', 'AVERAGE(ml_m5_rules[confidence])', '0.0%', '17 ML đánh giá & combo'),
    ('Confidence kiểm tra', 'AVERAGE(ml_m5_rules[test_confidence])', '0.0%', '17 ML đánh giá & combo'),
    ('Support', 'AVERAGE(ml_m5_rules[support])', '0.0000', '17 ML đánh giá & combo'),
    ('Số đơn có cả 2', 'SUM(ml_m5_rules[orders_both])', '#,0', '17 ML đánh giá & combo'),
    ('Ngày bất thường', 'COUNTROWS(ml_m7_anomalies)', '#,0', '18 ML bất thường, SP, QC'),
    ('Bất thường chưa giải thích', 'CALCULATE(COUNTROWS(ml_m7_anomalies), ml_m7_anomalies[explain] = "Chưa rõ – cần kiểm tra")', '#,0', '18 ML bất thường, SP, QC'),
    ('Bất thường cả 2 cách', 'CALCULATE(COUNTROWS(ml_m7_anomalies), ml_m7_anomalies[method] = "Cả hai")', '#,0', '18 ML bất thường, SP, QC'),
    ('Giá trị thực tế', 'SUM(ml_m7_anomalies[value])', '#,0', '18 ML bất thường, SP, QC'),
    ('Mức thường ngày', 'SUM(ml_m7_anomalies[expected])', '#,0', '18 ML bất thường, SP, QC'),
    ('Điểm z', 'AVERAGE(ml_m7_anomalies[z])', '0.0', '18 ML bất thường, SP, QC'),
    ('Đường bán chuẩn hoá', 'AVERAGE(ml_m8_centroids[value])', '0.00', '18 ML bất thường, SP, QC'),
    ('Số SP (M8)', 'COUNTROWS(ml_m8_product_clusters)', '#,0', '18 ML bất thường, SP, QC'),
    ('Xu hướng (M8)', 'AVERAGE(ml_m8_product_clusters[trend])', '0.00', '18 ML bất thường, SP, QC'),
    ('Dao động (M8)', 'AVERAGE(ml_m8_product_clusters[volatility])', '0.00', '18 ML bất thường, SP, QC'),
    ('SL TB / tháng (M8)', 'AVERAGE(ml_m8_product_clusters[avg_monthly_units])', '#,0', '18 ML bất thường, SP, QC'),
    ('Độ co giãn β', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m9", ml_model_metrics[metric] = "do_co_gian", REMOVEFILTERS(dim_ml_task))', '0.000', '18 ML bất thường, SP, QC'),
    ('β dùng mô phỏng', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m9", ml_model_metrics[metric] = "do_co_gian_mo_phong", REMOVEFILTERS(dim_ml_task))', '0.00', '18 ML bất thường, SP, QC'),
    ('M9 R² (tốt nhất)', 'CALCULATE(SUM(ml_model_metrics[value]), ml_model_metrics[task] = "m9", ml_model_metrics[metric] = "r2", ml_model_metrics[is_best_model] = TRUE(), REMOVEFILTERS(dim_ml_task))', '0.000', '18 ML bất thường, SP, QC'),
    ('Doanh số QC dự kiến', 'SUM(ml_m9_budget_curve[pred_gmv])', '#,0', '18 ML bất thường, SP, QC'),
    ('Chi phí QC mô phỏng', 'SUM(ml_m9_budget_curve[spend])', '#,0', '18 ML bất thường, SP, QC'),
    ('ROAS dự kiến', 'AVERAGE(ml_m9_budget_curve[pred_roas])', '0.00', '18 ML bất thường, SP, QC'),
    ('Listing (M9)', 'COUNTROWS(ml_m9_item_reco)', '#,0', '18 ML bất thường, SP, QC'),
    ('ROAS (M9)', 'DIVIDE(SUM(ml_m9_item_reco[gmv]), SUM(ml_m9_item_reco[spend]))', '0.00', '18 ML bất thường, SP, QC'),
    ('ROAS hoà vốn (M9)', 'AVERAGE(ml_m9_item_reco[breakeven_roas])', '0.00', '18 ML bất thường, SP, QC'),
    ('ROAS biên (M9)', 'AVERAGE(ml_m9_item_reco[marginal_roas])', '0.00', '18 ML bất thường, SP, QC'),
    ('Chi phí 30 ngày (M9)', 'SUM(ml_m9_item_reco[spend])', '#,0', '18 ML bất thường, SP, QC'),
    ('Doanh số 30 ngày (M9)', 'SUM(ml_m9_item_reco[gmv])', '#,0', '18 ML bất thường, SP, QC'),
]
