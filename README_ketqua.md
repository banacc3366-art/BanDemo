# VietRetail – Demo cục bộ Chương 2 & 3 (kết quả đo thực tế)

Chạy: `pip install duckdb pandas numpy pyarrow` rồi `python3 vietretail_demo.py` (≈2 phút, cần ~1,5 GB RAM, ~2 GB đĩa).

## Ánh xạ AWS → demo
S3 (3 bucket Medallion) → thư mục `s3/` · Firehose → trình mô phỏng buffer 64MB/60s · Glue Crawler/ETL → DuckDB SQL (cùng logic Mã lệnh 3.3) · Redshift → DuckDB (Star Schema) · RDS PostgreSQL 3NF → SQLite · SPICE → cube trong RAM · Step Functions → hàm `main()`.

## Dữ liệu (Bảng 3.2)
| Bảng | Số bản ghi |
|---|---|
| fact_retail_sales | 2,500,000 |
| dim_product | 12,500 |
| dim_customer | 185,000 |
| dim_store | 52 |
| dim_promotion | 240 |
| dim_channel | 12 |
| dim_date | 4,018 |

Hóa đơn: 685,000 · Raw JSON 698.0 MB → Parquet 99.6 MB → DuckDB 181.3 MB · Khóa mồ côi: 0

## Số liệu nghiệp vụ (mục 3.4.2)
Tổng doanh thu thuần **751.4 tỷ**, biên LN gộp **25.7%**. Theo miền: Miền Nam 340.7 tỷ (45.3%), Miền Bắc 276.0 tỷ (36.7%), Miền Trung 134.7 tỷ (17.9%).
Tháng 11: 85.1 tỷ (biên 25.4%), tháng 12: 94.1 tỷ, tháng 2: 44.4 tỷ, tháng 10 biên 27.2%.

## Test case (Bảng 3.3)
- TC-01 Firehose 10.000 sự kiện (mô phỏng đồng hồ): ĐẠT – 10,000/10.000 bản ghi, trễ 60.0s
- TC-02 DQ Gate: ĐẠT – hợp lệ 99,300, trùng bị khử 500, cách ly 200
- TC-03 SCD2 SKU-1024: ĐẠT – giá vốn/đơn vị theo quý: Q1=180,000đ, Q2=180,000đ, Q3=210,000đ, Q4=210,000đ
- TC-04 Pipeline 4 bước: ĐẠT – 20.1s
- TC-05 50 người dùng đồng thời + RLS: ĐẠT – trung bình 0.0172s, vi phạm RLS 0

## Benchmark (giây, trung bình; OLTP 3 lần, DW/SPICE 5 lần)
| Truy vấn | OLTP 3NF (SQLite) | Star Schema (DuckDB) | SPICE (cube RAM) | Nhanh hơn |
|---|---|---|---|---|
| Q1: Tổng hợp doanh thu vùng | 4.89 | 0.239 | 0.0025 | 20.5 lần |
| Q2: Top 20 SKU lợi nhuận/quý | 6.04 | 0.085 | 0.0006 | 70.9 lần |
| Q3: Giữ chân khách (Cohort) | 2.34 | 0.176 | 0.0030 | 13.3 lần |
| Q4: Biên LN ngành hàng (2 cấp) | 6.49 | 0.104 | 0.0024 | 62.2 lần |
| Q5: Hiệu quả khuyến mãi / ngày lễ | 3.45 | 0.068 | 0.0018 | 50.4 lần |

**Lưu ý:** thời gian chạy trên máy cá nhân (1 CPU) khác với AWS thật, nên các con số benchmark/pipeline không trùng Bảng 3.4 và TC-04 của báo cáo. Hãy dùng số đo ở đây hoặc ghi rõ là môi trường mô phỏng.
