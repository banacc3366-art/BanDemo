# VietRetail Streamlit Demo – Google Colab + GitHub

Ứng dụng Streamlit này trình bày kết quả mô phỏng Chương 3 từ `results.json`. Bộ sinh dữ liệu và pipeline nằm trong `vietretail_demo.py`.

## 1. Các màn hình của demo

- **Tổng quan:** doanh thu thuần, biên lợi nhuận, số hóa đơn, số dòng fact; doanh thu theo miền và theo tháng.
- **Phân tích:** xem doanh thu và biên lợi nhuận theo tháng; xem cơ cấu doanh thu theo miền.
- **Kiểm thử:** TC-01 Firehose mô phỏng, TC-02 DQ Gate, TC-03 SCD Type 2, TC-04 pipeline 4 bước, TC-05 tải đồng thời/RLS mô phỏng.
- **Benchmark:** so sánh SQLite 3NF, DuckDB Star Schema và cube RAM trên 5 truy vấn.
- **Dữ liệu & kiến trúc:** số bản ghi, dung lượng, khóa mồ côi và ánh xạ AWS sang công cụ mô phỏng.

## 2. Chạy pipeline trong Google Colab

Tải `vietretail_demo.py` và các file dự án lên Colab hoặc clone repository của bạn.

```python
# Trong Google Colab
!pip -q install -r requirements-colab.txt
```

Chạy bộ sinh dữ liệu và pipeline. Đặt OUT vào `/content` để tránh đường dẫn mặc định của máy khác:

```bash
!OUT=/content/vietretail_demo_out python vietretail_demo.py
```

Script có thể cần khoảng 1,5 GB RAM và khoảng 2 GB dung lượng đĩa, theo README kết quả gốc. Không nên chạy lại pipeline mỗi lần mở dashboard; hãy chạy một lần để tạo `results.json`.

Sau khi chạy xong, chép kết quả nhẹ vào thư mục repository:

```bash
!cp /content/vietretail_demo_out/results.json ./results.json
```

`results.json` là file đầu vào của ứng dụng Streamlit. Không commit thư mục sinh dữ liệu lớn (`s3/`, Parquet, DuckDB, SQLite) lên GitHub thông thường.

## 3. Chạy Streamlit

Trong môi trường có Streamlit:

```bash
streamlit run app.py
```

Colab không cung cấp một địa chỉ Streamlit công khai cố định. Để trình diễn lâu dài, nên triển khai từ GitHub bằng Streamlit Community Cloud.

## 4. Đưa dự án lên GitHub

Tạo một repository mới, ví dụ `vietretail-streamlit-demo`, rồi đưa các file sau lên:

```text
app.py
vietretail_demo.py
results.json
requirements.txt
requirements-colab.txt
README_COLAB_GITHUB.md
README_ketqua.md
.gitignore
```

Có thể dùng giao diện GitHub để upload các file trên. Nếu dùng Git trong Colab, cấu hình tên/email, commit và push từ repository đã clone; không ghi GitHub token trực tiếp vào notebook hoặc source code.

## 5. Triển khai Streamlit Community Cloud

1. Đẩy các file dự án lên GitHub.
2. Mở Streamlit Community Cloud và kết nối tài khoản GitHub.
3. Chọn repository, branch và file khởi chạy `app.py`.
4. Deploy. Ứng dụng đọc `results.json` nằm cùng thư mục với `app.py`.
5. Khi có kết quả pipeline mới, cập nhật `results.json` trong repository rồi redeploy/reboot ứng dụng.

## 6. Lưu ý về tính trung thực của kết quả

Đây là prototype mô phỏng AWS bằng công cụ chạy cục bộ:

| Thiết kế AWS trong báo cáo | Công cụ mô phỏng trong source |
|---|---|
| S3 Medallion | Thư mục Raw / Curated / Quarantine |
| Kinesis Data Firehose | Buffer + JSON.GZ |
| Glue Crawler / Glue ETL | DuckDB SQL + Parquet |
| Redshift Star Schema | DuckDB |
| RDS PostgreSQL 3NF | SQLite |
| QuickSight SPICE | Cube tổng hợp trong RAM |
| Step Functions | Hàm Python điều phối pipeline |

Các số đo trong `results.json` là kết quả mô phỏng SQLite/DuckDB/cube RAM, không phải số đo AWS. Chúng khác Bảng 3.4 và kết quả AWS viết trong Chương 3. Khi thuyết trình, cần nói rõ môi trường đo và không gọi thời gian DuckDB là thời gian Redshift hoặc cube RAM là QuickSight SPICE thật.

TC-05 cũng là mô phỏng lọc dữ liệu theo vùng bằng Python threads; chưa phải cấu hình RLS thực trên QuickSight. Nếu cần chứng minh dịch vụ AWS thật, phải triển khai và kiểm thử riêng trên tài khoản AWS.
