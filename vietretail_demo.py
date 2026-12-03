#!/usr/bin/env python3
"""VietRetail - demo cục bộ cho Chương 2 & 3 (thay thế AWS bằng công cụ chạy trên máy).
Ánh xạ: S3 -> thư mục s3/, Firehose -> trình mô phỏng buffer, Glue Crawler/ETL -> DuckDB SQL (tương đương PySpark),
Redshift -> DuckDB (cột, song song), RDS PostgreSQL 3NF -> SQLite (row-store), SPICE -> cube trong RAM, Step Functions -> run_pipeline()."""
import os, json, time, gzip, sqlite3, shutil, threading, statistics
import numpy as np, pandas as pd, duckdb

OUT = os.environ.get('OUT', '/home/claude/demo_out')
RAW, CUR, QUA = (f'{OUT}/s3/vietretail-{z}-zone-2026' for z in ('raw', 'curated', 'quarantine'))
QUA = f'{OUT}/s3/vietretail-quarantine-2026'
R = np.random.default_rng(2025); T0 = time.time(); RES = {}
def log(m): print(f'[{time.time()-T0:7.1f}s] {m}', flush=True)

# ---------- Mục tiêu hiệu chỉnh theo số liệu Chương 3 (tỷ VNĐ) ----------
MT = {1: 60, 2: 44.4, 3: 52, 4: 54, 5: 57, 6: 54, 7: 58, 8: 60, 9: 56, 10: 76.8, 11: 85.1, 12: 94.1}   # tổng 751,4
MM = {m: 25.55 for m in MT}; MM[10] = 27.2; MM[11] = 25.4                                              # biên LN gộp %
RS = {'Miền Nam': 340.7, 'Miền Bắc': 276.0, 'Miền Trung': 134.7}; TOT = 751.4
PROV = {'Miền Nam': [('TP.HCM', 8), ('Bình Dương', 3), ('Đồng Nai', 3), ('Cần Thơ', 3), ('Bà Rịa - Vũng Tàu', 3)],
        'Miền Bắc': [('Hà Nội', 9), ('Hải Phòng', 3), ('Quảng Ninh', 2), ('Bắc Ninh', 2), ('Thái Nguyên', 2)],
        'Miền Trung': [('Đà Nẵng', 5), ('Thừa Thiên Huế', 2), ('Khánh Hòa', 3), ('Nghệ An', 2)]}
MGR = ['Nguyễn Văn An', 'Trần Thị Bình', 'Lê Minh Châu', 'Phạm Quốc Dũng', 'Hoàng Thu Hà', 'Vũ Đức Khang', 'Đặng Thùy Linh', 'Bùi Anh Tuấn', 'Ngô Mai Phương', 'Đỗ Hải Nam']
CATS = {'Điện tử': (['Phụ kiện', 'Thiết bị âm thanh', 'Thiết bị thông minh'], 900e3), 'Thực phẩm & Đồ uống': (['Đồ khô', 'Đồ uống', 'Bánh kẹo'], 45e3),
        'Hóa mỹ phẩm': (['Chăm sóc da', 'Chăm sóc tóc', 'Vệ sinh cá nhân'], 120e3), 'Gia dụng': (['Nhà bếp', 'Phòng ngủ', 'Dọn dẹp'], 350e3),
        'Thời trang': (['Nam', 'Nữ', 'Phụ kiện thời trang'], 280e3), 'Mẹ & Bé': (['Sữa', 'Đồ chơi', 'Tã & Vệ sinh'], 200e3),
        'Văn phòng phẩm': (['Bút viết', 'Giấy', 'Dụng cụ'], 60e3), 'Thể thao': (['Giày dép', 'Dụng cụ tập', 'Quần áo thể thao'], 420e3)}
CL = list(CATS); BRANDS = ['Aurora', 'VinaHome', 'Saigon Co', 'HanoiPro', 'Lotus', 'Mekong', 'Pacific', 'Sunrise']
CH = ['POS', 'WEB', 'APP']; PAYP = ['CASH', 'CARD', 'EWALLET', 'QR']; PAYO = ['CARD', 'EWALLET', 'QR', 'COD']
PAYVN = {'CASH': 'Tiền mặt', 'CARD': 'Thẻ', 'EWALLET': 'Ví điện tử', 'QR': 'QR Pay', 'COD': 'COD'}
NS, NP, NC, NO, NL = 52, 12000, 160000, 685000, 2_500_000
def dkey(a): return ((a.astype('datetime64[Y]').astype(int) + 1970) * 10000 + (a.astype('datetime64[M]').astype(int) % 12 + 1) * 100 + (a - a.astype('datetime64[M]')).astype(int) + 1)

# ======================= 1. SINH DỮ LIỆU NGUỒN =======================
def make_dims():
    rows, n = [], 0
    for reg, lst in PROV.items():
        for city, k in lst:
            for j in range(k):
                n += 1; rows.append((f'ST{n:03d}', f'VietRetail {city} {j+1}', city, reg, R.choice(['A', 'B', 'C'], p=[.25, .45, .30]), round(float(R.uniform(150, 900)), 1), MGR[n % 10]))
    rows += [('ONL-WEB', 'VietRetail Online Web Hub', 'TP.HCM', 'Miền Nam', 'ONLINE', None, 'Ban TMĐT'), ('ONL-APP', 'VietRetail Mobile App Hub', 'Hà Nội', 'Miền Bắc', 'ONLINE', None, 'Ban TMĐT')]
    st = pd.DataFrame(rows, columns=['store_code', 'store_name', 'city_province', 'region_name', 'store_tier', 'area_sqm', 'manager_name']); st.insert(0, 'store_key', range(1, 53))
    # sản phẩm + SCD2
    ids = np.arange(1000, 1000 + NP); cat = np.arange(NP) % 8; base = np.array([CATS[CL[c]][1] for c in cat])
    price = np.maximum(5000, np.round(base * np.exp(R.normal(0, .55, NP)), -3)); cost = np.round(price * R.uniform(.60, .80, NP), -2)
    price[24], cost[24] = 260000, 180000                                    # SKU-1024 (TC-03)
    chg = np.zeros(NP, bool); chg[R.choice(np.delete(np.arange(NP), 24), 499, replace=False)] = True; chg[24] = True
    cdate = (np.datetime64('2025-02-01') + R.integers(0, 300, NP)).astype('datetime64[D]'); cdate[24] = np.datetime64('2025-07-01')
    f = R.uniform(1.05, 1.15, NP); p2, c2 = np.round(price * f, -3), np.round(cost * f, -2); p2[24], c2[24] = 260000, 210000
    l2 = [CATS[CL[c]][0][i % 3] for i, c in enumerate(cat)]; br = [BRANDS[i % 8] for i in range(NP)]
    def prow(i, key, pr, co, ef, et, cur): return (key, f'SKU-{ids[i]}', f'{l2[i]} {br[i]} {ids[i]}', CL[cat[i]], l2[i], br[i], pr, co, f'Nhà cung cấp {i%40+1}', ef, et, cur)
    pr = [prow(i, i + 1, price[i], cost[i], '2024-01-01', str(cdate[i] - 1) if chg[i] else '9999-12-31', not chg[i]) for i in range(NP)]
    ci = np.where(chg)[0]; key2 = np.zeros(NP, int); key2[ci] = NP + 1 + np.arange(len(ci))
    pr += [prow(i, key2[i], p2[i], c2[i], str(cdate[i]), '9999-12-31', True) for i in ci]
    dp = pd.DataFrame(pr, columns=['product_key', 'product_sku', 'product_name', 'category_l1', 'category_l2', 'brand_name', 'unit_list_price', 'standard_cost', 'supplier_name', 'effective_from', 'effective_to', 'is_current'])
    for c in ('effective_from', 'effective_to'): dp[c] = pd.to_datetime(dp[c]).dt.date
    PR = np.zeros(NP + len(ci) + 1); CO = PR.copy(); PR[dp.product_key] = dp.unit_list_price; CO[dp.product_key] = dp.standard_cost
    # khách hàng + SCD2 hạng thẻ
    tier = R.choice(['Silver', 'Gold', 'VIP'], NC, p=[.65, .27, .08]); up = R.choice(np.where(tier != 'VIP')[0], 25000, replace=False)
    ud = (np.datetime64('2025-03-01') + R.integers(0, 270, NC)).astype('datetime64[D]'); k2 = np.zeros(NC, int); k2[up] = NC + 1 + np.arange(25000)
    age = R.choice(['18-24', '25-34', '35-44', '45-54', '55+'], NC); gen = R.choice(['Nam', 'Nữ'], NC)
    cr = [(i + 1, f'C{i+1:07d}', age[i], gen[i], tier[i], 'N/A', '2020-01-01', str(ud[i] - 1) if k2[i] else '9999-12-31', not k2[i]) for i in range(NC)]
    nt = {'Silver': 'Gold', 'Gold': 'VIP'}
    cr += [(int(k2[i]), f'C{i+1:07d}', age[i], gen[i], nt[tier[i]], 'N/A', str(ud[i]), '9999-12-31', True) for i in up]
    dc = pd.DataFrame(cr, columns=['customer_key', 'customer_id', 'age_group', 'gender', 'loyalty_tier', 'rfm_segment', 'effective_from', 'effective_to', 'is_current'])
    for c in ('effective_from', 'effective_to'): dc[c] = pd.to_datetime(dc[c]).dt.date
    # khuyến mãi (240 chiến dịch, PR000 = không KM)
    sp = [('BLACK FRIDAY', '2025-11-21', '2025-11-30', 'PCT', .30), ('SINGLES DAY 11.11', '2025-11-10', '2025-11-12', 'PCT', .20), ('GIÁNG SINH & NĂM MỚI', '2025-12-15', '2025-12-26', 'PCT', .20),
          ('ĐÓN TẾT', '2025-01-10', '2025-01-28', 'PCT', .15), ('QUỐC TẾ PHỤ NỮ 8/3', '2025-03-05', '2025-03-09', 'PCT', .15), ('LỄ 30/4 - 1/5', '2025-04-26', '2025-05-02', 'PCT', .15), ('QUỐC KHÁNH 2/9', '2025-08-30', '2025-09-03', 'PCT', .10), ('KHAI GIẢNG', '2025-08-15', '2025-09-05', 'PCT', .10)]
    rows = [(0, 'PR000', 'Không khuyến mãi', 'NONE', 0.0, '2020-01-01', '2030-12-31')] + [(i + 1, f'PR{i+1:03d}', *s[:3], s[4], s[1], s[2]) for i, s in enumerate(sp)]
    rows = [(a, b, c, (sp[a - 1][3] if 1 <= a <= 8 else None), v, s, e) for a, b, c, _, v, s, e in rows] if False else rows
    rows = [(0, 'PR000', 'Không khuyến mãi', 'NONE', 0.0, '2020-01-01', '2030-12-31')]
    for i, s in enumerate(sp): rows.append((i + 1, f'PR{i+1:03d}', s[0], s[3], s[4], s[1], s[2]))
    for i in range(len(sp) + 1, 240):
        s0 = np.datetime64('2025-01-01') + int(R.integers(0, 350)); pct = R.random() < .6
        rows.append((i, f'PR{i:03d}', f'Chiến dịch {"giảm %" if pct else "Voucher"} #{i}', 'PCT' if pct else 'CASH', float(R.choice([.05, .10, .15])) if pct else float(R.choice([20000, 50000, 100000])), str(s0), str(s0 + int(R.integers(3, 22)))))
    dpm = pd.DataFrame(rows, columns=['promotion_key', 'promo_code', 'campaign_name', 'discount_type', 'discount_value', 'start_date', 'end_date'])
    for c in ('start_date', 'end_date'): dpm[c] = pd.to_datetime(dpm[c]).dt.date
    chn = [(1 + i, f'{c}-{p}', {'POS': 'Cửa hàng (POS)', 'WEB': 'Website', 'APP': 'Mobile App'}[c], PAYVN[p], 'N/A' if c == 'POS' else ['GHN', 'GHTK', 'ViettelPost'][i % 3])
           for i, (c, p) in enumerate([('POS', p) for p in PAYP] + [(c, p) for c in ('WEB', 'APP') for p in PAYO])]
    dch = pd.DataFrame(chn, columns=['channel_key', 'channel_code', 'channel_name', 'payment_method', 'shipping_partner'])
    d = pd.date_range('2020-01-01', '2030-12-31'); hol = {'01-01', '04-30', '05-01', '09-02', '12-25'}
    tet = set(pd.date_range('2025-01-25', '2025-02-02').strftime('%Y-%m-%d')) | {'2025-11-28'}
    dd = pd.DataFrame({'date_key': d.strftime('%Y%m%d').astype(int), 'full_date': d.date, 'day_of_week': d.day_name(), 'week_of_year': d.isocalendar().week.astype(int).values,
                       'month_num': d.month, 'month_name': d.month_name(), 'quarter': 'Q' + d.quarter.astype(str), 'fiscal_year': d.year,
                       'is_holiday': [x.strftime('%m-%d') in hol or x.strftime('%Y-%m-%d') in tet for x in d], 'is_weekend': d.dayofweek >= 5})
    return dict(st=st, dp=dp, dc=dc, dpm=dpm, dch=dch, dd=dd), dict(PR=PR, CO=CO, key2=key2, chg=chg, ck=dkey(cdate), k2=k2, uk=dkey(ud))

def gen_facts(D, A):
    st = D['st']; L = 1 + R.poisson(2.65, NO); d = NL - L.sum()
    if d < 0: L[R.choice(np.where(L > 1)[0], -d, replace=False)] -= 1
    elif d > 0: L[R.choice(NO, d, replace=False)] += 1
    days = np.arange('2025-01-01', '2026-01-01', dtype='datetime64[D]'); mm = days.astype('datetime64[M]').astype(int) % 12 + 1; dow = (days.astype(int) + 3) % 7
    w = np.where(dow >= 5, 1.25, 1.0); sp = {'2025-11-28': 3, '2025-11-11': 1.8, '2025-12-24': 1.6, '2025-12-25': 1.5, '2025-01-01': 1.3}
    for k, v in sp.items(): w[days == np.datetime64(k)] *= v
    w[(days >= np.datetime64('2025-01-25')) & (days <= np.datetime64('2025-02-02'))] *= .6
    for m in MT: w[mm == m] *= MT[m] / w[mm == m].sum()
    od = R.choice(365, NO, p=w / w.sum()); odk = dkey(days)[od]
    chn = R.choice(3, NO, p=[.62, .22, .16]); sw = st.store_tier[:50].map({'A': 1.6, 'B': 1.0, 'C': .6}).values
    sk = np.where(chn == 0, 1 + R.choice(50, NO, p=sw / sw.sum()), np.where(chn == 1, 51, 52))
    pp, po = R.choice(4, NO, p=[.35, .30, .15, .20]), R.choice(4, NO, p=[.30, .25, .15, .30]); chk = np.where(chn == 0, 1 + pp, np.where(chn == 1, 5 + po, 9 + po))
    ci = np.minimum((NC * R.random(NO) ** 1.6).astype(int), NC - 1); member = (chn > 0) | (R.random(NO) < .65)
    ck = np.where(A['k2'][ci] > 0, np.where(odk >= A['uk'][ci], A['k2'][ci], ci + 1), ci + 1); cust = np.where(member, ci + 1, -1); ckey = np.where(member, ck, -1)
    dpm = D['dpm']; ps, pe = pd.to_datetime(dpm.start_date).values.astype('datetime64[D]'), pd.to_datetime(dpm.end_date).values.astype('datetime64[D]')
    opr = np.zeros(NO, int); groups = np.split(np.argsort(od, kind='stable'), np.cumsum(np.bincount(od, minlength=365))[:-1])
    for i, oi in enumerate(groups):
        act = np.where((ps <= days[i]) & (pe >= days[i]) & (dpm.promotion_key.values > 0))[0]
        if len(act):
            pu = .55 if (np.datetime64('2025-11-20') <= days[i] <= np.datetime64('2025-11-30') or np.datetime64('2025-12-15') <= days[i] <= np.datetime64('2025-12-26')) else .25
            m = R.random(len(oi)) < pu; opr[oi[m]] = R.choice(act, m.sum())
    hr = np.where(chn == 0, R.integers(8, 22, NO), R.integers(0, 24, NO)); ots = days[od].astype('datetime64[s]') + (hr * 3600 + R.integers(0, 3600, NO)).astype('timedelta64[s]')
    ol = np.repeat(np.arange(NO), L); ln = np.arange(NL) - np.repeat(np.cumsum(L) - L, L) + 1
    pidx = np.minimum((NP * R.random(NL) ** 1.8).astype(int), NP - 1); qty = np.minimum(1 + R.poisson(.6, NL), 6)
    dk = odk[ol]; pk = np.where(A['chg'][pidx] & (dk >= A['ck'][pidx]), A['key2'][pidx], pidx + 1)
    lp = A['PR'][pk]; uc = A['CO'][pk] * np.where(pidx == 24, 1, R.uniform(.97, 1.03, NL)); pkey = opr[ol]
    rate = np.where(dpm.discount_type.values[pkey] == 'PCT', dpm.discount_value.values[pkey], 0.0); cash = np.where(dpm.discount_type.values[pkey] == 'CASH', dpm.discount_value.values[pkey], 0.0)
    dsc = lambda g: np.round(np.minimum(g * rate + cash, .3 * g), -2)
    reg = st.region_name.map({r: i for i, r in enumerate(RS)}).values[sk[ol] - 1]; mo = mm[od][ol]; cl = reg * 12 + mo - 1
    T = np.array([MT[m] * RS[r] / TOT * 1e9 for r in RS for m in range(1, 13)]); sc = pidx != 24; up_ = lp.copy()
    for _ in range(8):
        g = qty * up_; net = g - dsc(g); cur = np.bincount(cl[sc], net[sc], 36); fx = np.bincount(cl[~sc], net[~sc], 36)
        up_ = np.where(sc, np.round(up_ * ((T - fx) / cur)[cl], -2), lp)
    g = qty * up_; ds = dsc(g); net = g - ds; netc = np.bincount(cl, net, 36)
    tc = np.array([netc[r * 12 + m - 1] * (1 - MM[m] / 100) for r in range(3) for m in range(1, 13)])
    cg = qty * uc; cur = np.bincount(cl[sc], cg[sc], 36); fx = np.bincount(cl[~sc], cg[~sc], 36); uc = np.where(sc, np.round(uc * ((tc - fx) / cur)[cl]), uc)
    raw = pd.DataFrame(dict(ch=chn[ol].astype('int8'), order_no=(ol + 1).astype('int32'), line_no=ln.astype('int16'), sku=(pidx + 1000).astype('int32'), store_key=sk[ol].astype('int16'),
                            cust=cust[ol].astype('int32'), promo_key=pkey.astype('int16'), channel_key=chk[ol].astype('int8'), ts=ots[ol], quantity=qty.astype('int8'),
                            price=up_.astype('float64'), discount=ds, cost=uc))
    return raw

def write_raw(raw, D, path, inject=True):
    """Ghi JSON thô (Bronze) phân vùng year=/month=/day=, có chèn bản ghi trùng & lỗi để kiểm thử DQ Gate."""
    if inject:
        dup = raw.iloc[R.choice(len(raw), 12500, replace=False)]; er = raw.iloc[R.choice(len(raw), 5000, replace=False)].copy()
        er['order_no'] = 9_000_000 + np.arange(5000); h = 2500; er.iloc[:h, er.columns.get_loc('quantity')] = -1; er.iloc[h:, er.columns.get_loc('discount')] = er.price.iloc[h:] * er.quantity.iloc[h:] * 2 + 1000
        raw = pd.concat([raw, dup, er], ignore_index=True)
    con = duckdb.connect(); con.register('r', raw); con.register('s', D['st']); con.register('p', D['dpm']); con.register('c', D['dch'])
    shutil.rmtree(path, ignore_errors=True); os.makedirs(path)
    con.execute(f"""COPY (SELECT (['POS','WEB','APP'])[ch+1]||'-'||lpad(order_no::VARCHAR,7,'0') AS order_id, line_no, 'SKU-'||sku AS product_sku, s.store_code,
        CASE WHEN cust>0 THEN 'C'||lpad(cust::VARCHAR,7,'0') END AS customer_id, p.promo_code, c.channel_code,
        CASE WHEN ch=0 THEN 'POS-SQLSERVER' ELSE 'ECOM-POSTGRES' END AS source_system, strftime(ts,'%Y-%m-%d %H:%M:%S') AS transaction_time, quantity, price, discount, cost,
        year(ts)::VARCHAR AS year, lpad(month(ts)::VARCHAR,2,'0') AS month, lpad(day(ts)::VARCHAR,2,'0') AS day
        FROM r JOIN s USING(store_key) JOIN p ON p.promotion_key=r.promo_key JOIN c USING(channel_key))
        TO '{path}' (FORMAT JSON, PARTITION_BY (year,month,day), OVERWRITE_OR_IGNORE true)""")
    return len(raw)

# ======================= 2. ETL (tương đương Glue PySpark - Mã lệnh 3.3) =======================
def crawler(src, con):
    con.execute(f"CREATE OR REPLACE TEMP VIEW bronze AS SELECT * FROM read_json_auto('{src}/**/*.json', format='newline_delimited')")
    cat = {'database': 'vietretail_catalog', 'table': 'pos_sales', 'columns': {r[0]: r[1] for r in con.execute('DESCRIBE bronze').fetchall()}}
    os.makedirs(f'{OUT}/catalog', exist_ok=True); json.dump(cat, open(f'{OUT}/catalog/vietretail_catalog.json', 'w'), indent=1); return cat

def glue_etl(src, cur, qua, con):
    con.execute(f"""CREATE OR REPLACE TEMP TABLE typed AS SELECT order_id,line_no,product_sku,store_code,customer_id,promo_code,channel_code,source_system,
        try_cast(transaction_time AS TIMESTAMP) tx_ts, try_cast(strftime(try_cast(transaction_time AS TIMESTAMP),'%Y%m%d') AS INT) date_key,
        try_cast(quantity AS INT) quantity_sold, try_cast(price AS DECIMAL(12,2)) unit_price, coalesce(try_cast(discount AS DECIMAL(12,2)),0) discount_amount, try_cast(cost AS DECIMAL(12,2)) unit_cost
        FROM read_json_auto('{src}/**/*.json', format='newline_delimited')""")
    ok = "coalesce(order_id IS NOT NULL AND product_sku IS NOT NULL AND quantity_sold>0 AND unit_price>=0 AND discount_amount<=quantity_sold*unit_price,false)"   # Data Quality Gate
    n_raw = con.execute('SELECT count(*) FROM typed').fetchone()[0]; n_bad = con.execute(f'SELECT count(*) FROM typed WHERE NOT {ok}').fetchone()[0]
    for p in (cur, qua): shutil.rmtree(p, ignore_errors=True)
    os.makedirs(f'{qua}/sales_errors'); os.makedirs(cur); con.execute(f"COPY (SELECT *,'DQ_FAIL' reason FROM typed WHERE NOT {ok}) TO '{qua}/sales_errors/part-0.parquet' (FORMAT PARQUET)")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE curated AS SELECT *, quantity_sold*unit_price gross_revenue, quantity_sold*unit_price-discount_amount net_revenue, quantity_sold*unit_cost cogs_cost,
        quantity_sold*unit_price-discount_amount-quantity_sold*unit_cost gross_profit, year(tx_ts) AS "year", month(tx_ts) AS "month" FROM typed WHERE {ok}
        QUALIFY row_number() OVER (PARTITION BY order_id,line_no,product_sku,store_code ORDER BY tx_ts DESC)=1""")      # khử trùng lặp bằng Window Function
    n_cur = con.execute('SELECT count(*) FROM curated').fetchone()[0]
    con.execute(f"COPY curated TO '{cur}/fact_sales_curated' (FORMAT PARQUET, COMPRESSION SNAPPY, PARTITION_BY (year,month), OVERWRITE_OR_IGNORE true)")
    return dict(raw=n_raw, invalid=n_bad, duplicates=n_raw - n_bad - n_cur, curated=n_cur)

# ======================= 3. KHO DỮ LIỆU (Star Schema) =======================
DDL = """CREATE SCHEMA IF NOT EXISTS vietretail_dw;
CREATE TABLE vietretail_dw.dim_date(date_key INTEGER PRIMARY KEY, full_date DATE, day_of_week VARCHAR, week_of_year SMALLINT, month_num SMALLINT, month_name VARCHAR, quarter VARCHAR, fiscal_year SMALLINT, is_holiday BOOLEAN, is_weekend BOOLEAN);
CREATE TABLE vietretail_dw.dim_product(product_key INTEGER PRIMARY KEY, product_sku VARCHAR, product_name VARCHAR, category_l1 VARCHAR, category_l2 VARCHAR, brand_name VARCHAR, unit_list_price DECIMAL(12,2), standard_cost DECIMAL(12,2), supplier_name VARCHAR, effective_from DATE, effective_to DATE, is_current BOOLEAN);
CREATE TABLE vietretail_dw.dim_store(store_key INTEGER PRIMARY KEY, store_code VARCHAR UNIQUE, store_name VARCHAR, city_province VARCHAR, region_name VARCHAR, store_tier VARCHAR, area_sqm DECIMAL(8,2), manager_name VARCHAR);
CREATE TABLE vietretail_dw.dim_customer(customer_key INTEGER PRIMARY KEY, customer_id VARCHAR, age_group VARCHAR, gender VARCHAR, loyalty_tier VARCHAR, rfm_segment VARCHAR, effective_from DATE, effective_to DATE, is_current BOOLEAN);
CREATE TABLE vietretail_dw.dim_promotion(promotion_key INTEGER PRIMARY KEY, promo_code VARCHAR, campaign_name VARCHAR, discount_type VARCHAR, discount_value DECIMAL(12,2), start_date DATE, end_date DATE);
CREATE TABLE vietretail_dw.dim_channel(channel_key INTEGER PRIMARY KEY, channel_code VARCHAR, channel_name VARCHAR, payment_method VARCHAR, shipping_partner VARCHAR);
CREATE SEQUENCE vietretail_dw.seq_fact;
CREATE TABLE vietretail_dw.fact_retail_sales(sales_fact_key BIGINT DEFAULT nextval('vietretail_dw.seq_fact'), date_key INTEGER NOT NULL, product_key INTEGER NOT NULL, store_key INTEGER NOT NULL,
  customer_key INTEGER NOT NULL, promotion_key INTEGER NOT NULL DEFAULT 0, channel_key INTEGER NOT NULL, order_id VARCHAR NOT NULL, quantity_sold INTEGER NOT NULL,
  gross_revenue DECIMAL(15,2) NOT NULL, discount_amount DECIMAL(15,2) NOT NULL DEFAULT 0, net_revenue DECIMAL(15,2) NOT NULL, cogs_cost DECIMAL(15,2) NOT NULL, gross_profit DECIMAL(15,2) NOT NULL);"""
LOAD = """INSERT INTO vietretail_dw.fact_retail_sales(date_key,product_key,store_key,customer_key,promotion_key,channel_key,order_id,quantity_sold,gross_revenue,discount_amount,net_revenue,cogs_cost,gross_profit)
SELECT s.date_key, COALESCE(p.product_key,-1), COALESCE(st.store_key,-1), COALESCE(c.customer_key,-1), COALESCE(pr.promotion_key,0), COALESCE(ch.channel_key,1),
 s.order_id, s.quantity_sold, s.gross_revenue, s.discount_amount, s.net_revenue, s.cogs_cost, s.gross_profit
FROM vietretail_dw.stg_retail_sales s
LEFT JOIN vietretail_dw.dim_product p ON s.product_sku=p.product_sku AND s.tx_ts::DATE BETWEEN p.effective_from AND p.effective_to
LEFT JOIN vietretail_dw.dim_store st ON s.store_code=st.store_code
LEFT JOIN vietretail_dw.dim_customer c ON s.customer_id=c.customer_id AND s.tx_ts::DATE BETWEEN c.effective_from AND c.effective_to
LEFT JOIN vietretail_dw.dim_promotion pr ON s.promo_code=pr.promo_code
LEFT JOIN vietretail_dw.dim_channel ch ON s.channel_code=ch.channel_code"""

def load_dw(D, cur, dbpath):
    if os.path.exists(dbpath): os.remove(dbpath)
    con = duckdb.connect(dbpath); con.execute("SET memory_limit='1500MB'; SET threads=1")
    for s in DDL.split(';\n'): con.execute(s)
    for t, k in [('dim_date', 'dd'), ('dim_product', 'dp'), ('dim_store', 'st'), ('dim_customer', 'dc'), ('dim_promotion', 'dpm'), ('dim_channel', 'dch')]:
        con.register('x', D[k]); con.execute(f'INSERT INTO vietretail_dw.{t} SELECT * FROM x'); con.unregister('x')
    con.execute(f"CREATE TABLE vietretail_dw.stg_retail_sales AS SELECT * FROM read_parquet('{cur}/fact_sales_curated/*/*/*.parquet', hive_partitioning=true)")   # COPY ... FORMAT PARQUET
    con.execute(LOAD); con.execute('DROP TABLE vietretail_dw.stg_retail_sales'); con.execute('ANALYZE')
    con.execute("""CREATE TEMP TABLE rfm AS WITH b AS (SELECT c.customer_id, max(f.date_key) rec, count(DISTINCT f.order_id) fr, sum(f.net_revenue) mo FROM vietretail_dw.fact_retail_sales f
        JOIN vietretail_dw.dim_customer c USING(customer_key) GROUP BY 1), s AS (SELECT customer_id, ntile(5) OVER (ORDER BY rec) r, ntile(5) OVER (ORDER BY fr, mo) f FROM b)
        SELECT customer_id, CASE WHEN r>=4 AND f>=4 THEN 'Champions' WHEN r>=3 AND f>=3 THEN 'Loyal' WHEN r>=4 THEN 'Mới/Tiềm năng' WHEN r<=2 AND f>=3 THEN 'Nguy cơ rời bỏ' ELSE 'Ngủ đông' END seg FROM s""")
    con.execute("UPDATE vietretail_dw.dim_customer SET rfm_segment='Chưa mua' WHERE customer_id NOT IN (SELECT customer_id FROM rfm)")
    con.execute("UPDATE vietretail_dw.dim_customer c SET rfm_segment=r.seg FROM rfm r WHERE c.customer_id=r.customer_id"); return con

# ======================= 4. CUBE (SPICE) cho Dashboard =======================
def build_cubes(con):
    q = lambda s: con.execute(s).df(); V = 'vietretail_dw.'
    cat_ix = {c: i for i, c in enumerate(CL)}
    a = q(f"""SELECT d.month_num m, f.store_key-1 s, split_part(ch.channel_code,'-',1) ch, p.category_l1 c, sum(net_revenue)::DOUBLE net, sum(gross_profit)::DOUBLE gp, sum(discount_amount)::DOUBLE disc, sum(gross_revenue)::DOUBLE gross, sum(quantity_sold) qty
        FROM {V}fact_retail_sales f JOIN {V}dim_date d USING(date_key) JOIN {V}dim_channel ch USING(channel_key) JOIN {V}dim_product p USING(product_key) GROUP BY ALL""")
    a['ch'] = a.ch.map({'POS': 0, 'WEB': 1, 'APP': 2}); a['c'] = a.c.map(cat_ix)
    b = q(f"""SELECT d.month_num m, f.store_key-1 s, split_part(ch.channel_code,'-',1) ch, count(DISTINCT order_id) orders FROM {V}fact_retail_sales f JOIN {V}dim_date d USING(date_key) JOIN {V}dim_channel ch USING(channel_key) GROUP BY ALL""")
    b['ch'] = b.ch.map({'POS': 0, 'WEB': 1, 'APP': 2})
    top = q(f"""SELECT * FROM (SELECT d.quarter qt, st.region_name reg, p.product_sku sku, any_value(p.product_name) name, any_value(p.category_l1) cat, sum(gross_profit)::DOUBLE gp, sum(net_revenue)::DOUBLE net,
        row_number() OVER (PARTITION BY d.quarter, st.region_name ORDER BY sum(gross_profit) DESC) rk FROM {V}fact_retail_sales f JOIN {V}dim_date d USING(date_key) JOIN {V}dim_store st USING(store_key) JOIN {V}dim_product p USING(product_key) GROUP BY d.quarter, st.region_name, p.product_sku) WHERE rk<=20""")
    promo = q(f"""SELECT pr.promotion_key k, any_value(pr.campaign_name) name, any_value(pr.discount_type) typ, count(*) orders, sum(o.n)::DOUBLE net, sum(o.d)::DOUBLE disc, sum(o.g)::DOUBLE gp FROM
        (SELECT order_id, any_value(promotion_key) pk, sum(net_revenue) n, sum(discount_amount) d, sum(gross_profit) g FROM {V}fact_retail_sales GROUP BY 1) o JOIN {V}dim_promotion pr ON pr.promotion_key=o.pk GROUP BY 1 ORDER BY 1""")
    rfm = q(f"""SELECT c.rfm_segment seg, count(DISTINCT c.customer_id) cust, sum(f.net_revenue)::DOUBLE net, count(DISTINCT f.order_id) orders FROM {V}fact_retail_sales f JOIN {V}dim_customer c USING(customer_key) GROUP BY 1""")
    coh = q(f"""WITH o AS (SELECT DISTINCT c.customer_id, d.month_num m FROM {V}fact_retail_sales f JOIN {V}dim_customer c USING(customer_key) JOIN {V}dim_date d USING(date_key) WHERE f.customer_key>0),
        fi AS (SELECT customer_id, min(m) cm FROM o GROUP BY 1) SELECT cm, o.m-cm off, count(*) n FROM o JOIN fi USING(customer_id) GROUP BY ALL ORDER BY 1,2""")
    st = q(f'SELECT store_key-1 i, store_code, store_name, region_name, city_province FROM {V}dim_store ORDER BY 1')
    return dict(A=a, B=b, top=top, promo=promo, rfm=rfm, coh=coh, stores=st)

# ======================= 5. BENCHMARK: SQLite 3NF (OLTP) vs DuckDB Star vs SPICE =======================
def build_oltp(con, path):
    if os.path.exists(path): os.remove(path)
    lite = sqlite3.connect(path); lite.executescript('PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-262144')
    V = 'vietretail_dw.'
    ords = con.execute(f"""SELECT f.order_id, strftime(any_value(d.full_date),'%Y-%m-%d') order_date, any_value(st.store_code) store_code, any_value(c.customer_id) customer_id, any_value(pr.promo_code) promo_code
        FROM {V}fact_retail_sales f JOIN {V}dim_date d USING(date_key) JOIN {V}dim_store st USING(store_key) LEFT JOIN {V}dim_customer c ON c.customer_key=f.customer_key AND f.customer_key>0 JOIN {V}dim_promotion pr USING(promotion_key) GROUP BY f.order_id""").df()
    ords.to_sql('orders', lite, index=False)
    for i, ch in enumerate(iter(lambda: None, 1)): break
    off = 0
    while True:
        l = con.execute(f"""SELECT f.order_id, f.sales_fact_key line_no, p.product_sku sku, f.quantity_sold qty, f.gross_revenue/f.quantity_sold price, f.discount_amount disc, f.cogs_cost/f.quantity_sold cost
            FROM {V}fact_retail_sales f JOIN {V}dim_product p USING(product_key) ORDER BY f.sales_fact_key LIMIT 500000 OFFSET {off}""").df()
        if l.empty: break
        l.to_sql('order_lines', lite, index=False, if_exists='append'); off += len(l)
    con.execute(f"SELECT DISTINCT product_sku sku, product_name, category_l1 cat1, category_l2 cat2 FROM {V}dim_product WHERE is_current").df().to_sql('products', lite, index=False)
    con.execute(f"SELECT store_code, region_name region FROM {V}dim_store").df().to_sql('stores', lite, index=False)
    con.execute(f"SELECT strftime(full_date,'%Y-%m-%d') d, is_holiday::INT is_holiday FROM {V}dim_date").df().to_sql('calendar', lite, index=False)
    lite.executescript('CREATE INDEX ix_l ON order_lines(order_id); CREATE UNIQUE INDEX ix_o ON orders(order_id); CREATE INDEX ix_od ON orders(order_date); CREATE UNIQUE INDEX ix_p ON products(sku); CREATE UNIQUE INDEX ix_s ON stores(store_code); CREATE UNIQUE INDEX ix_c ON calendar(d); ANALYZE')
    return lite

NET, GP = 'l.qty*l.price-l.disc', 'l.qty*l.price-l.disc-l.qty*l.cost'
QS = {  # (OLTP 3NF SQLite, Star Schema DuckDB)
 'Q1: Tổng hợp doanh thu vùng': (f"SELECT substr(o.order_date,1,7),s.region,SUM({NET}),COUNT(DISTINCT l.order_id) FROM order_lines l JOIN orders o ON o.order_id=l.order_id JOIN stores s ON s.store_code=o.store_code GROUP BY 1,2",
   "SELECT d.month_num,st.region_name,SUM(net_revenue),COUNT(DISTINCT order_id) FROM vietretail_dw.fact_retail_sales f JOIN vietretail_dw.dim_date d USING(date_key) JOIN vietretail_dw.dim_store st USING(store_key) GROUP BY 1,2"),
 'Q2: Top 20 SKU lợi nhuận/quý': (f"SELECT * FROM (SELECT q,sku,gp,ROW_NUMBER() OVER (PARTITION BY q ORDER BY gp DESC) rn FROM (SELECT (CAST(substr(o.order_date,6,2) AS INT)+2)/3 q,l.sku,SUM({GP}) gp FROM order_lines l JOIN orders o ON o.order_id=l.order_id GROUP BY 1,2)) WHERE rn<=20",
   "SELECT * FROM (SELECT d.quarter,p.product_sku,SUM(gross_profit) gp,ROW_NUMBER() OVER (PARTITION BY d.quarter ORDER BY SUM(gross_profit) DESC) rn FROM vietretail_dw.fact_retail_sales f JOIN vietretail_dw.dim_date d USING(date_key) JOIN vietretail_dw.dim_product p USING(product_key) GROUP BY 1,2) WHERE rn<=20"),
 'Q3: Giữ chân khách (Cohort)': ("WITH m AS (SELECT DISTINCT customer_id,CAST(substr(order_date,6,2) AS INT) mo FROM orders WHERE customer_id IS NOT NULL),f AS (SELECT customer_id,MIN(mo) cm FROM m GROUP BY 1) SELECT cm,m.mo-cm,COUNT(*) FROM m JOIN f USING(customer_id) GROUP BY 1,2",
   "WITH m AS (SELECT DISTINCT c.customer_id,d.month_num mo FROM vietretail_dw.fact_retail_sales f JOIN vietretail_dw.dim_customer c USING(customer_key) JOIN vietretail_dw.dim_date d USING(date_key)),f AS (SELECT customer_id,MIN(mo) cm FROM m GROUP BY 1) SELECT cm,m.mo-cm,COUNT(*) FROM m JOIN f USING(customer_id) GROUP BY 1,2"),
 'Q4: Biên LN ngành hàng (2 cấp)': (f"SELECT p.cat1,p.cat2,SUM({NET}),SUM(l.qty*l.cost),SUM(l.disc),100.0*SUM({GP})/SUM({NET}) FROM order_lines l JOIN products p ON p.sku=l.sku GROUP BY 1,2",
   "SELECT p.category_l1,p.category_l2,SUM(net_revenue),SUM(cogs_cost),SUM(discount_amount),100.0*SUM(gross_profit)/SUM(net_revenue) FROM vietretail_dw.fact_retail_sales f JOIN vietretail_dw.dim_product p USING(product_key) GROUP BY 1,2"),
 'Q5: Hiệu quả khuyến mãi / ngày lễ': (f"SELECT c.is_holiday,(o.promo_code<>'PR000') pr,SUM({NET}),COUNT(DISTINCT o.order_date) FROM order_lines l JOIN orders o ON o.order_id=l.order_id JOIN calendar c ON c.d=o.order_date GROUP BY 1,2",
   "SELECT d.is_holiday,(f.promotion_key<>0) pr,SUM(net_revenue),COUNT(DISTINCT d.date_key) FROM vietretail_dw.fact_retail_sales f JOIN vietretail_dw.dim_date d USING(date_key) GROUP BY 1,2")}

def timeit(fn, n):
    t = []
    for _ in range(n): s = time.perf_counter(); fn(); t.append(time.perf_counter() - s)
    return statistics.mean(t)

def benchmark(con, lite, cubes):
    A, top, promo, coh = cubes['A'].merge(cubes['stores'][['i', 'region_name']], left_on='s', right_on='i'), cubes['top'], cubes['promo'], cubes['coh']
    spice = [lambda: A.groupby(['m', 'region_name']).net.sum(), lambda: top[top.qt == 'Q1'].head(20), lambda: coh.pivot(index='cm', columns='off', values='n'), lambda: A.groupby('c')[['net', 'gp', 'disc']].sum(), lambda: promo.groupby('typ')[['net', 'disc']].sum()]
    out = []
    for (name, (sq, dq)), sp in zip(QS.items(), spice):
        log(f'benchmark {name}'); dq_, sq_ = dq, sq
        r = timeit(lambda: lite.execute(sq_).fetchall(), 3); w = timeit(lambda: con.execute(dq_).fetchall(), 5); s = timeit(sp, 5)
        out.append(dict(query=name, rds_sqlite=r, dw_duckdb=w, spice=s, speedup=r / w))
    return out

# ======================= 6. TEST CASES =======================
def tc01_firehose(D, raw):
    """Mô phỏng Kinesis Data Firehose: buffer 64MB / 60s, nén GZIP, tiền tố year/month/day (đồng hồ mô phỏng)."""
    ev = raw.sample(10000, random_state=1); BUF_MB, BUF_S = 64, 60; clock, buf, size, first, files, delivered = 0.0, [], 0, None, [], []
    base = f'{RAW}/firehose/vietretail-pos-stream/year=2025/month=12/day=31'; os.makedirs(base, exist_ok=True)
    def flush(t):
        nonlocal buf, size, first
        if buf:
            fn = f'{base}/part-{len(files):04d}.json.gz'; gzip.open(fn, 'wt').write('\n'.join(buf)); files.append(fn); delivered.append(t - first); buf, size, first = [], 0, None
    for i, (_, r) in enumerate(ev.iterrows() if False else enumerate(ev.itertuples(index=False))):
        clock = i * (50.0 / 10000)                          # 10.000 sự kiện gửi liên tục trong ~50 giây
        buf.append(json.dumps(dict(order_no=int(r.order_no), sku=int(r.sku), qty=int(r.quantity), price=float(r.price)))); size += len(buf[-1]); first = clock if first is None else first
        if size >= BUF_MB * 2 ** 20 or clock - first >= BUF_S: flush(clock)
    flush(max(clock, (first or 0) + BUF_S) if buf else clock)
    n = sum(len(gzip.open(f, 'rt').read().splitlines()) for f in files)
    return dict(sent=10000, stored=n, files=len(files), delivery_latency_s=round(max(delivered), 1) if delivered else None, passed=(n == 10000 and max(delivered) <= 65))

def tc02_dq(raw, D):
    """Lô 100.000 dòng = 99.300 hợp lệ + 500 trùng + 200 lỗi."""
    sub = raw.iloc[R.choice(len(raw), 99300, replace=False)].copy(); base = f'{OUT}/tc02'; shutil.rmtree(base, ignore_errors=True)
    n = duckdb.connect(); t = write_raw.__wrapped__(sub, D, f'{base}/raw') if hasattr(write_raw, '__wrapped__') else None
    # chèn đúng 500 trùng + 200 lỗi
    dup = sub.iloc[:500]; er = sub.iloc[500:700].copy(); er['order_no'] = 9_500_000 + np.arange(200); er.iloc[:100, er.columns.get_loc('quantity')] = -2
    er.iloc[100:, er.columns.get_loc('discount')] = er.price.iloc[100:] * er.quantity.iloc[100:] * 3 + 5000
    write_raw(pd.concat([sub, dup, er], ignore_index=True), D, f'{base}/raw', inject=False); c = duckdb.connect()
    r = glue_etl(f'{base}/raw', f'{base}/cur', f'{base}/qua', c); q = c.execute(f"SELECT count(*) FROM read_parquet('{base}/qua/sales_errors/*.parquet')").fetchone()[0]
    return dict(batch=r['raw'], valid_curated=r['curated'], duplicates_removed=r['duplicates'], quarantined=q, passed=(r['raw'] == 100000 and r['curated'] == 99300 and r['duplicates'] == 500 and q == 200))

def tc03_scd2(con):
    V = 'vietretail_dw.'
    ver = con.execute(f"SELECT product_key,unit_list_price,standard_cost,effective_from,effective_to,is_current FROM {V}dim_product WHERE product_sku='SKU-1024' ORDER BY 1").fetchall()
    q = con.execute(f"SELECT d.quarter, sum(f.cogs_cost)/sum(f.quantity_sold) cost_per_unit, sum(f.quantity_sold) qty, sum(f.gross_profit) gp FROM {V}fact_retail_sales f JOIN {V}dim_date d USING(date_key) JOIN {V}dim_product p USING(product_key) WHERE p.product_sku='SKU-1024' GROUP BY 1 ORDER BY 1").fetchall()
    cp = {r[0]: float(r[1]) for r in q}; ok = len(ver) == 2 and str(ver[0][4]) == '2025-06-30' and not ver[0][5] and ver[1][5] and all(abs(cp[k] - 180000) < 1 for k in ('Q1', 'Q2')) and all(abs(cp[k] - 210000) < 1 for k in ('Q3', 'Q4'))
    return dict(versions=[[v[0], float(v[2]), str(v[3]), str(v[4]), v[5]] for v in ver], by_quarter=[[r[0], float(r[1]), int(r[2]), float(r[3])] for r in q], passed=bool(ok))

def tc04_pipeline(D, steps):
    t = sum(s['seconds'] for s in steps); return dict(steps=steps, total_seconds=round(t, 1), passed=t < 600 and all(s['ok'] for s in steps))

def tc05_concurrency(cubes):
    A = cubes['A'].merge(cubes['stores'][['i', 'region_name']], left_on='s', right_on='i'); lat, viol = [], []; roles = ['Miền Bắc', 'Miền Trung', 'Miền Nam']
    def user(u):
        reg = roles[u % 3]; cube = A[A.region_name == reg]                       # Row-Level Security
        for k in range(10):
            s = time.perf_counter(); r = cube[(cube.m >= 1 + k % 6)].groupby(['m', 'c'])[['net', 'gp']].sum(); lat.append(time.perf_counter() - s)
            if set(cube.region_name) != {reg}: viol.append(u)
    th = [threading.Thread(target=user, args=(u,)) for u in range(50)]; [t.start() for t in th]; [t.join() for t in th]
    return dict(users=50, interactions=len(lat), mean_s=round(statistics.mean(lat), 4), p95_s=round(float(np.percentile(lat, 95)), 4), rls_violations=len(viol), passed=statistics.mean(lat) < 1 and not viol)

# ======================= 7. CHẠY TOÀN BỘ (Step Functions: Retail-EndToEnd-ETL-Pipeline) =======================
def main():
    shutil.rmtree(OUT, ignore_errors=True); os.makedirs(RAW); log('Sinh dữ liệu nguồn (ERP/CRM/POS/E-Commerce)...')
    D, A = make_dims(); raw = gen_facts(D, A); n_raw = write_raw(raw, D, f'{RAW}/pos_sales'); log(f'Raw Zone: {n_raw:,} bản ghi (gồm trùng/lỗi chèn thêm)')
    D['st'].to_csv(f'{RAW}/erp_stores.csv', index=False); D['dp'].to_csv(f'{RAW}/erp_products.csv', index=False); D['dc'].astype(str).to_json(f'{RAW}/crm_customers.json', orient='records', lines=True); D['dpm'].astype(str).to_json(f'{RAW}/crm_promotions.json', orient='records', lines=True)
    RES['tc01'] = tc01_firehose(D, raw); log(f"TC-01 {RES['tc01']}")
    RES['tc02'] = tc02_dq(raw, D); log(f"TC-02 {RES['tc02']}")
    steps, c = [], duckdb.connect(); con = None
    def step(name, fn):
        s = time.perf_counter()
        try: r = fn(); ok = True
        except Exception as e: r, ok = repr(e), False
        steps.append(dict(step=name, seconds=round(time.perf_counter() - s, 2), ok=ok)); (None if ok else print('ERR', r)); log(f'STEP {name}: {steps[-1]["seconds"]}s'); return r
    step('1. Glue Crawler (quét lược đồ -> Data Catalog)', lambda: crawler(f'{RAW}/pos_sales', c))
    etl = step('2. Glue ETL (DQ Gate + dedup + Parquet)', lambda: glue_etl(f'{RAW}/pos_sales', CUR, QUA, c)); RES['etl'] = etl; log(etl)
    holder = {}
    step('3. Redshift COPY + nạp Star Schema', lambda: holder.update(con=load_dw(D, CUR, f'{OUT}/warehouse.duckdb'))); con = holder['con']
    cubes = {}; step('4. QuickSight SPICE Refresh (cube)', lambda: cubes.update(build_cubes(con)))
    RES['tc03'] = tc03_scd2(con); RES['tc04'] = tc04_pipeline(D, steps); RES['tc05'] = tc05_concurrency(cubes)
    for k in ('tc03', 'tc04', 'tc05'): log(f'{k} passed={RES[k]["passed"]}')
    V = 'vietretail_dw.'
    RES['counts'] = {t: con.execute(f'SELECT count(*) FROM {V}{t}').fetchone()[0] for t in ('fact_retail_sales', 'dim_product', 'dim_customer', 'dim_store', 'dim_promotion', 'dim_channel', 'dim_date')}
    RES['orders'] = con.execute(f'SELECT count(DISTINCT order_id) FROM {V}fact_retail_sales').fetchone()[0]
    RES['orphans'] = con.execute(f'SELECT count(*) FROM {V}fact_retail_sales WHERE product_key<0 OR store_key<0').fetchone()[0]
    RES['by_region'] = con.execute(f"SELECT st.region_name, round(sum(net_revenue)/1e9,1), round(100*sum(net_revenue)/(SELECT sum(net_revenue) FROM {V}fact_retail_sales),1) FROM {V}fact_retail_sales f JOIN {V}dim_store st USING(store_key) GROUP BY 1 ORDER BY 2 DESC").fetchall()
    RES['by_month'] = con.execute(f"SELECT d.month_num, round(sum(net_revenue)/1e9,1), round(100*sum(gross_profit)/sum(net_revenue),1) FROM {V}fact_retail_sales f JOIN {V}dim_date d USING(date_key) GROUP BY 1 ORDER BY 1").fetchall()
    RES['total'] = con.execute(f"SELECT round(sum(net_revenue)/1e9,1), round(100*sum(gross_profit)/sum(net_revenue),1) FROM {V}fact_retail_sales").fetchone()
    du = lambda p: round(sum(os.path.getsize(os.path.join(a, f)) for a, _, fs in os.walk(p) for f in fs) / 2 ** 20, 1)
    RES['sizes_mb'] = dict(raw_json=du(f'{RAW}/pos_sales'), parquet=du(f'{CUR}/fact_sales_curated'), duckdb=round(os.path.getsize(f'{OUT}/warehouse.duckdb') / 2 ** 20, 1))
    for n in ('A', 'B', 'top', 'promo', 'rfm', 'coh', 'stores'): cubes[n].to_pickle(f'{OUT}/cube_{n}.pkl')
    log('Dựng OLTP 3NF (SQLite) để đối chứng...'); lite = build_oltp(con, f'{OUT}/oltp_3nf.sqlite'); RES['benchmark'] = benchmark(con, lite, cubes)
    json.dump(RES, open(f'{OUT}/results.json', 'w'), indent=1, ensure_ascii=False, default=str); log('XONG -> results.json')

if __name__ == '__main__': main()
