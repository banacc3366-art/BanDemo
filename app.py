from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parent
RESULTS_PATH = ROOT / "results.json"

st.set_page_config(
    page_title="VietRetail | Retail Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data(show_spinner=False)
def load_json(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def fmt_int(value: Any) -> str:
    try:
        return f"{int(value):,}".replace(",", ".")
    except (TypeError, ValueError):
        return "—"


def fmt_float(value: Any, digits: int = 2) -> str:
    try:
        return f"{float(value):,.{digits}f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except (TypeError, ValueError):
        return "—"


def status_label(passed: Any) -> str:
    return "ĐẠT · PASS" if bool(passed) else "CHƯA ĐẠT · FAIL"


def make_month_frame(data: dict[str, Any]) -> pd.DataFrame:
    rows = data.get("by_month", [])
    df = pd.DataFrame(rows, columns=["month", "revenue_bn", "gross_margin_pct"])
    if not df.empty:
        df["month_label"] = df["month"].map(lambda x: f"Tháng {int(x):02d}")
    return df


def render_overview(data: dict[str, Any]) -> None:
    total = data.get("total", [None, None])
    revenue = total[0] if len(total) > 0 else None
    margin = total[1] if len(total) > 1 else None
    counts = data.get("counts", {})

    st.subheader("Tổng quan kinh doanh năm 2025")
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Doanh thu thuần", f"{fmt_float(revenue, 1)} tỷ VNĐ")
    k2.metric("Biên lợi nhuận gộp", f"{fmt_float(margin, 1)}%")
    k3.metric("Số hóa đơn", fmt_int(data.get("orders")))
    k4.metric("Chi tiết giao dịch", fmt_int(counts.get("fact_retail_sales")))

    left, right = st.columns([1, 1])
    with left:
        st.markdown("#### Doanh thu theo khu vực")
        regions = pd.DataFrame(
            data.get("by_region", []),
            columns=["Khu vực", "Doanh thu (tỷ VNĐ)", "Tỷ trọng (%)"],
        )
        if not regions.empty:
            fig = go.Figure(
                go.Bar(
                    x=regions["Doanh thu (tỷ VNĐ)"],
                    y=regions["Khu vực"],
                    orientation="h",
                    text=[f"{fmt_float(x, 1)} tỷ · {fmt_float(p, 1)}%" for x, p in zip(regions["Doanh thu (tỷ VNĐ)"], regions["Tỷ trọng (%)"])],
                    textposition="auto",
                    hovertemplate="%{y}<br>Doanh thu: %{x:.1f} tỷ VNĐ<extra></extra>",
                )
            )
            fig.update_layout(height=330, margin=dict(l=5, r=10, t=10, b=5), xaxis_title="Tỷ VNĐ", yaxis_title="")
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(regions, hide_index=True, use_container_width=True)

    with right:
        st.markdown("#### Xu hướng doanh thu và biên lợi nhuận")
        monthly = make_month_frame(data)
        if not monthly.empty:
            fig = go.Figure()
            fig.add_trace(go.Bar(x=monthly["month_label"], y=monthly["revenue_bn"], name="Doanh thu (tỷ VNĐ)"))
            fig.add_trace(go.Scatter(x=monthly["month_label"], y=monthly["gross_margin_pct"], name="Biên lợi nhuận (%)", mode="lines+markers", yaxis="y2"))
            fig.update_layout(
                height=400,
                margin=dict(l=5, r=10, t=10, b=5),
                yaxis=dict(title="Doanh thu (tỷ VNĐ)"),
                yaxis2=dict(title="Biên lợi nhuận (%)", overlaying="y", side="right", showgrid=False),
                legend=dict(orientation="h", y=1.12),
            )
            st.plotly_chart(fig, use_container_width=True)

    st.info(
        "Điểm nổi bật: doanh thu tháng 12 đạt 94,1 tỷ VNĐ; tháng 2 là 44,4 tỷ VNĐ. "
        "Biên lợi nhuận tháng 10 đạt 27,2%, sau đó tháng 11 là 25,4%."
    )


def render_analysis(data: dict[str, Any]) -> None:
    st.subheader("Phân tích doanh thu")
    monthly = make_month_frame(data)
    if monthly.empty:
        st.warning("results.json chưa có dữ liệu doanh thu theo tháng.")
        return

    selected_month = st.selectbox(
        "Chọn tháng để xem chi tiết",
        options=monthly["month"].astype(int).tolist(),
        format_func=lambda x: f"Tháng {x:02d}",
    )
    row = monthly.loc[monthly["month"] == selected_month].iloc[0]
    a, b, c = st.columns(3)
    a.metric("Doanh thu thuần", f"{fmt_float(row['revenue_bn'], 1)} tỷ VNĐ")
    b.metric("Biên lợi nhuận gộp", f"{fmt_float(row['gross_margin_pct'], 1)}%")
    a_month = int(selected_month)
    c.metric("Tháng được chọn", f"{a_month:02d}/2025")

    fig = go.Figure()
    fig.add_trace(go.Bar(x=monthly["month_label"], y=monthly["revenue_bn"], name="Doanh thu"))
    fig.add_trace(go.Scatter(x=[row["month_label"]], y=[row["revenue_bn"]], mode="markers", name="Tháng đang chọn", marker=dict(size=13)))
    fig.update_layout(height=330, margin=dict(l=5, r=5, t=10, b=5), yaxis_title="Tỷ VNĐ")
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Bộ kết quả hiện có lưu tổng hợp độc lập theo tháng và theo khu vực; không có bảng giao chéo khu vực × tháng để lọc đồng thời hai chiều.")

    regions = pd.DataFrame(data.get("by_region", []), columns=["Khu vực", "Doanh thu (tỷ VNĐ)", "Tỷ trọng (%)"])
    if not regions.empty:
        region = st.selectbox("Xem cơ cấu khu vực", regions["Khu vực"].tolist())
        rr = regions.loc[regions["Khu vực"] == region].iloc[0]
        st.write(f"**{region}:** {fmt_float(rr['Doanh thu (tỷ VNĐ)'], 1)} tỷ VNĐ, chiếm {fmt_float(rr['Tỷ trọng (%)'], 1)}% doanh thu toàn chuỗi.")


def render_tests(data: dict[str, Any]) -> None:
    st.subheader("Kết quả 5 kịch bản kiểm thử – Bảng 3.3")
    tests = [
        ("TC-01", "Thu thập POS gần thời gian thực", data.get("tc01", {})),
        ("TC-02", "Kiểm soát chất lượng dữ liệu (DQ Gate)", data.get("tc02", {})),
        ("TC-03", "Quản lý lịch sử giá vốn (SCD Type 2)", data.get("tc03", {})),
        ("TC-04", "Chạy pipeline ETL 4 bước", data.get("tc04", {})),
        ("TC-05", "Tải đồng thời và mô phỏng RLS", data.get("tc05", {})),
    ]
    cols = st.columns(5)
    for col, (code, title, result) in zip(cols, tests):
        with col:
            passed = result.get("passed", False)
            st.metric(code, "PASS" if passed else "FAIL")
            st.caption(title)

    st.divider()
    t1, t2, t3, t4, t5 = st.tabs(["TC-01", "TC-02", "TC-03", "TC-04", "TC-05"])
    with t1:
        x = data.get("tc01", {})
        a, b, c = st.columns(3)
        a.metric("Sự kiện gửi", fmt_int(x.get("sent")))
        b.metric("Sự kiện ghi nhận", fmt_int(x.get("stored")))
        c.metric("Độ trễ mô phỏng", f"{fmt_float(x.get('delivery_latency_s'), 1)} giây")
        st.write(f"Số tệp đầu ra: **{fmt_int(x.get('files'))}** · Trạng thái: **{status_label(x.get('passed'))}**")
        st.caption("Đây là mô phỏng buffer Firehose bằng đồng hồ/tệp GZIP, không phải Kinesis Data Firehose thật.")

    with t2:
        x = data.get("tc02", {})
        frame = pd.DataFrame([
            ["Tổng lô đầu vào", x.get("batch", 0)],
            ["Bản ghi hợp lệ sau làm sạch/khử trùng", x.get("valid_curated", 0)],
            ["Bản ghi trùng đã loại", x.get("duplicates_removed", 0)],
            ["Bản ghi lỗi chuyển cách ly", x.get("quarantined", 0)],
        ], columns=["Chỉ tiêu", "Số bản ghi"])
        st.dataframe(frame, hide_index=True, use_container_width=True)
        st.write(f"Trạng thái: **{status_label(x.get('passed'))}**")

    with t3:
        x = data.get("tc03", {})
        versions = x.get("versions", [])
        if versions:
            vdf = pd.DataFrame(versions, columns=["Product key", "Giá vốn/đơn vị (đ)", "Hiệu lực từ", "Hiệu lực đến", "Hiện hành"])
            st.markdown("**Hai phiên bản lịch sử của SKU-1024**")
            st.dataframe(vdf, hide_index=True, use_container_width=True)
        q = x.get("by_quarter", [])
        if q:
            qdf = pd.DataFrame(q, columns=["Quý", "Giá vốn/đơn vị (đ)", "Số lượng", "Lợi nhuận gộp (đ)"])
            st.markdown("**Giá vốn áp dụng theo quý**")
            st.dataframe(qdf, hide_index=True, use_container_width=True)
        st.write(f"Trạng thái: **{status_label(x.get('passed'))}**")

    with t4:
        x = data.get("tc04", {})
        steps = pd.DataFrame(x.get("steps", []))
        if not steps.empty:
            steps = steps.rename(columns={"step": "Bước pipeline", "seconds": "Thời gian (giây)", "ok": "Thành công"})
            st.dataframe(steps, hide_index=True, use_container_width=True)
            fig = go.Figure(go.Bar(x=steps["Thời gian (giây)"], y=steps["Bước pipeline"], orientation="h", text=steps["Thời gian (giây)"], textposition="auto"))
            fig.update_layout(height=300, margin=dict(l=5, r=5, t=5, b=5), xaxis_title="Giây")
            st.plotly_chart(fig, use_container_width=True)
        st.metric("Tổng thời gian pipeline mô phỏng", f"{fmt_float(x.get('total_seconds'), 1)} giây")
        st.write(f"Trạng thái: **{status_label(x.get('passed'))}**")
        st.caption("Pipeline 4 bước được mô phỏng bằng các hàm Python/DuckDB, không gọi Step Functions, Glue, Redshift hoặc QuickSight thật.")

    with t5:
        x = data.get("tc05", {})
        a, b, c, d = st.columns(4)
        a.metric("Người dùng mô phỏng", fmt_int(x.get("users")))
        b.metric("Lượt tương tác", fmt_int(x.get("interactions")))
        c.metric("Độ trễ trung bình", f"{fmt_float(x.get('mean_s'), 4)} giây")
        d.metric("Vi phạm RLS", fmt_int(x.get("rls_violations")))
        st.write(f"P95: **{fmt_float(x.get('p95_s'), 4)} giây** · Trạng thái: **{status_label(x.get('passed'))}**")
        st.caption("RLS trong mã hiện tại là kiểm tra lọc dữ liệu theo miền trong các luồng Python đồng thời; không phải cấu hình Row-Level Security của QuickSight/AWS.")


def render_benchmark(data: dict[str, Any]) -> None:
    st.subheader("Benchmark 5 truy vấn Q1–Q5")
    rows = data.get("benchmark", [])
    if not rows:
        st.warning("results.json chưa có benchmark.")
        return
    df = pd.DataFrame(rows)
    df = df.rename(columns={
        "query": "Truy vấn",
        "rds_sqlite": "OLTP mô phỏng – SQLite (s)",
        "dw_duckdb": "DW mô phỏng – DuckDB (s)",
        "spice": "Cube RAM mô phỏng (s)",
        "speedup": "Hệ số SQLite/DuckDB (lần)",
    })
    display = df.copy()
    for col in ["OLTP mô phỏng – SQLite (s)", "DW mô phỏng – DuckDB (s)", "Cube RAM mô phỏng (s)", "Hệ số SQLite/DuckDB (lần)"]:
        display[col] = display[col].map(lambda x: fmt_float(x, 4))
    st.dataframe(display, hide_index=True, use_container_width=True)

    raw = pd.DataFrame(rows)
    fig = go.Figure()
    fig.add_trace(go.Bar(name="OLTP SQLite", x=raw["query"], y=raw["rds_sqlite"]))
    fig.add_trace(go.Bar(name="Star Schema DuckDB", x=raw["query"], y=raw["dw_duckdb"]))
    fig.add_trace(go.Bar(name="Cube RAM", x=raw["query"], y=raw["spice"]))
    fig.update_layout(barmode="group", height=430, yaxis_type="log", yaxis_title="Thời gian (giây, thang log)", xaxis_title="Nhóm truy vấn", legend=dict(orientation="h", y=1.12), margin=dict(l=5, r=5, t=30, b=5))
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Số liệu trong biểu đồ lấy từ results.json của bản mô phỏng SQLite/DuckDB/cube RAM. Không thay thế số đo AWS trong Bảng 3.4 của báo cáo.")


def render_data_architecture(data: dict[str, Any]) -> None:
    st.subheader("Bộ dữ liệu và kiến trúc mô phỏng")
    counts = data.get("counts", {})
    count_rows = [{"Bảng": k, "Số bản ghi": v} for k, v in counts.items()]
    if count_rows:
        st.dataframe(pd.DataFrame(count_rows), hide_index=True, use_container_width=True)

    size = data.get("sizes_mb", {})
    s1, s2, s3 = st.columns(3)
    s1.metric("Raw JSON", f"{fmt_float(size.get('raw_json'), 1)} MB")
    s2.metric("Curated Parquet", f"{fmt_float(size.get('parquet'), 1)} MB")
    s3.metric("DuckDB", f"{fmt_float(size.get('duckdb'), 1)} MB")
    st.metric("Khóa mồ côi", fmt_int(data.get("orphans")))

    st.markdown("#### Ánh xạ dịch vụ AWS sang thành phần mô phỏng")
    mapping = pd.DataFrame([
        ["Amazon S3 / Medallion", "Thư mục Raw / Curated / Quarantine"],
        ["Kinesis Data Firehose", "Bộ đệm + tệp JSON.GZ"],
        ["AWS Glue Crawler / ETL", "DuckDB SQL + Data Quality Gate + Parquet"],
        ["Amazon Redshift", "DuckDB Star Schema"],
        ["Amazon RDS PostgreSQL 3NF", "SQLite 3NF dùng đối chứng"],
        ["Amazon QuickSight SPICE", "Các cube tổng hợp trong RAM"],
        ["AWS Step Functions", "Hàm pipeline Python trong main()"],
    ], columns=["Dịch vụ trong thiết kế", "Thành phần thực hiện trong demo"])
    st.dataframe(mapping, hide_index=True, use_container_width=True)
    st.warning("Đây là prototype chạy bằng dữ liệu tổng hợp và công cụ mô phỏng cục bộ. Demo không tạo/tính phí tài nguyên AWS và không chứng minh các dịch vụ AWS đã được triển khai thật.")


st.sidebar.title("VietRetail")
st.sidebar.caption("Retail Data Warehouse · Chapter 3 Prototype")
upload = st.sidebar.file_uploader("Nạp results.json khác (không bắt buộc)", type=["json"])

try:
    if upload is not None:
        data = json.load(upload)
        source_label = "Tệp JSON vừa tải lên"
    elif RESULTS_PATH.exists():
        data = load_json(str(RESULTS_PATH))
        source_label = "results.json trong repository"
    else:
        st.error("Không tìm thấy results.json. Hãy đặt file cạnh app.py hoặc tải file JSON ở thanh bên.")
        st.stop()
except (json.JSONDecodeError, OSError) as exc:
    st.error(f"Không đọc được results.json: {exc}")
    st.stop()

st.sidebar.caption(f"Nguồn dữ liệu: {source_label}")
st.sidebar.caption("Bộ dữ liệu: năm 2025 · synthetic data")
st.title("📊 VietRetail – Retail Analytics Dashboard")
st.caption("Demo kiểm chứng Chương 3: dữ liệu bán lẻ đa kênh, ETL, Star Schema, kiểm thử và benchmark.")

pages = st.tabs(["Tổng quan", "Phân tích", "Kiểm thử TC-01 → TC-05", "Benchmark Q1 → Q5", "Dữ liệu & kiến trúc"])
with pages[0]:
    render_overview(data)
with pages[1]:
    render_analysis(data)
with pages[2]:
    render_tests(data)
with pages[3]:
    render_benchmark(data)
with pages[4]:
    render_data_architecture(data)

st.divider()
st.caption("VietRetail prototype · Dữ liệu mô phỏng · Kết quả phụ thuộc môi trường chạy và cấu hình máy.")
