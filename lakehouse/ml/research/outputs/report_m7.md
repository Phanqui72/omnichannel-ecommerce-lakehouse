# M7 — Phát hiện ngày bán bất thường — độ nhạy ngưỡng


## Kết quả

Không có nhãn "bất thường thật"; dùng ngày đôi (sự kiện đã biết, bán tăng mạnh) làm phép thử: phương pháp tốt bắt được nhiều ngày đôi mà không gắn cờ quá nhiều ngày thường.

| phuong_phap | cua_so | tham_so | ti_le_bat_thuong | bat_ngay_doi | ti_le_ngay_thuong_bi_bat | jaccard_voi_z3_5 |
|---|---|---|---|---|---|---|
| robust z | 14 | 2.5000 | 0.0995 | 0.6667 | 0.0803 | – |
| robust z | 14 | 3.0000 | 0.0612 | 0.6111 | 0.0425 | – |
| robust z | 14 | 3.5000 | 0.0484 | 0.6111 | 0.0293 | – |
| robust z | 14 | 4.0000 | 0.0429 | 0.6111 | 0.0236 | – |
| robust z | 14 | 5.0000 | 0.0320 | 0.5556 | 0.0142 | – |
| Isolation Forest | 14 | 0.0050 | 0.0055 | 0.1667 | 0.0000 | 0.1132 |
| Isolation Forest | 14 | 0.0100 | 0.0100 | 0.3056 | 0.0000 | 0.2075 |
| Isolation Forest | 14 | 0.0200 | 0.0201 | 0.5833 | 0.0000 | 0.3636 |
| Isolation Forest | 14 | 0.0500 | 0.0502 | 0.7500 | 0.0179 | 0.5000 |
| robust z | 28 | 2.5000 | 0.0877 | 0.6667 | 0.0680 | – |
| robust z | 28 | 3.0000 | 0.0621 | 0.6667 | 0.0415 | – |
| robust z | 28 | 3.5000 | 0.0484 | 0.6111 | 0.0293 | – |
| robust z | 28 | 4.0000 | 0.0384 | 0.5833 | 0.0198 | – |
| robust z | 28 | 5.0000 | 0.0301 | 0.5556 | 0.0123 | – |
| Isolation Forest | 28 | 0.0050 | 0.0055 | 0.1667 | 0.0000 | 0.1132 |
| Isolation Forest | 28 | 0.0100 | 0.0100 | 0.3056 | 0.0000 | 0.2075 |
| Isolation Forest | 28 | 0.0200 | 0.0201 | 0.5278 | 0.0009 | 0.3393 |
| Isolation Forest | 28 | 0.0500 | 0.0502 | 0.7222 | 0.0179 | 0.3846 |
| robust z | 56 | 2.5000 | 0.0913 | 0.6667 | 0.0718 | – |
| robust z | 56 | 3.0000 | 0.0603 | 0.6667 | 0.0397 | – |
| robust z | 56 | 3.5000 | 0.0466 | 0.6667 | 0.0255 | – |
| robust z | 56 | 4.0000 | 0.0393 | 0.6111 | 0.0198 | – |
| robust z | 56 | 5.0000 | 0.0292 | 0.5556 | 0.0113 | – |
| Isolation Forest | 56 | 0.0050 | 0.0055 | 0.1667 | 0.0000 | 0.1176 |
| Isolation Forest | 56 | 0.0100 | 0.0100 | 0.3056 | 0.0000 | 0.2157 |
| Isolation Forest | 56 | 0.0200 | 0.0201 | 0.5556 | 0.0019 | 0.4038 |
| Isolation Forest | 56 | 0.0500 | 0.0502 | 0.7778 | 0.0179 | 0.3947 |


![Độ nhạy ngưỡng và cửa sổ](figures/m7_01_do_nhay.png)

*Hình: Độ nhạy ngưỡng và cửa sổ*
