# Nhịp thị trường Việt Nam — Toàn sàn HOSE (Market Pulse Engine)

> **Đồ án cá nhân cuối kỳ — Học phần: Gói phần mềm ứng dụng cho tài chính 1**
> - **Trường:** Trường Đại học Kinh tế - Luật (ĐHQG TP.HCM) — Khoa Tài chính - Ngân hàng
> - **Mã lớp học phần:** `261BFF401101` | **Học kỳ 1 — Năm học 2026–2027**
> - **Sinh viên thực hiện:** Huỳnh Hoàng Huyên | **MSSV:** `K224141664`
> - **Đối tượng người dùng:** Nhà đầu tư cá nhân và chuyên viên phân tích
> - **Chế độ vận hành:** Chỉ đọc dữ liệu thị trường (**Read-Only**), tuyệt đối không đặt lệnh giao dịch.

> **Tuyên bố sử dụng có trách nhiệm:** Đây là công cụ phân tích định lượng phục vụ mục đích học thuật, không cấu thành khuyến nghị mua, bán hoặc nắm giữ chứng khoán.

---

## 1. Giới thiệu & Kiến trúc hệ thống (7 lớp)

**Nhịp thị trường Việt Nam** tổng hợp dữ liệu thực tế toàn sàn HOSE (chỉ số trọng tâm `VNINDEX`) trên **4 trụ cột định lượng** (Độ rộng thị trường 30%, Thanh khoản xác nhận 25%, Ổn định biến động 20%, Dòng tiền & Khối ngoại rổ Core 30 25%), chuẩn hóa Z-score sang thang điểm `0–100` theo nguyên tắc **không nhìn trước tương lai (No Look-Ahead Bias)** trên tập nền cố định 3 năm (`2023-11-01` → `2026-11-01`) để phân loại 5 trạng thái thị trường và sinh 6 nhóm cảnh báo thống kê.

Hệ thống áp dụng **kiến trúc Adapter 7 lớp**:

```text
[1. Cấu hình & Nhật ký]     src/config.py (.env, UTC+7, ẩn khóa bí mật)
          │
[2. Tầng Adapter API]       src/providers/ (BaseMarketDataProvider, Factory)
          │                   ├── SSIProvider (SSI FastConnect API v3: REST + WebSocket — Đã triển khai)
          │                   └── NEOProvider (VPBankS NEO API: 5 req/s, IPv4 — Khung sẵn sàng chuyển nguồn)
          ▼
[3. Chuẩn hóa & Lưu trữ]    src/data/ (cleaner.py, database.py SQLite WAL 6 bảng, ingest_historical.py, stream_recorder.py)
          │
[4. Logic Tài chính]        src/finance/ (breadth.py, liquidity.py, volatility.py, cashflow.py — Pure Functions)
          │
[5. Phân tích & Cảnh báo]   src/analytics/ (calibration.py, alerts.py, market_pulse.py, pipeline.py)
          │
[6. Giao diện tương tác]    src/app/ (Streamlit + Plotly: data_loader.py, charts.py, components.py, main.py)
          │
[7. Kiểm thử & Kiểm chứng]  tests/ (31 unit tests Pytest offline + verify_and_crosscheck.py)
```
Cấu trúc thư mục dự án

```
PlaintextK224141664_HuynhHoangHuyen_NEOAPI_FinTech/
├── .env.example                                 # Mẫu cấu hình biến môi trường (không chứa khóa thật)
├── .gitignore                                   # Chặn commit .env, .venv, data/*.db, logs/
├── requirements.txt                             # Danh sách thư viện Python
├── README.md                                    # Tài liệu hướng dẫn dự án
├── data/                                        # CSDL SQLite cục bộ (data/market_pulse.db — không commit)
├── data_sample/                                 # Bộ dữ liệu mẫu thật đã làm sạch (CSV + JSON tái lập)
├── docs/                                        # Đặc tả kiến trúc & báo cáo kiểm chứng Phần 6
├── report/                                      # Báo cáo cuối kỳ (.md, .docx) & script xuất Word
├── src/
│   ├── config.py                                # Quản lý cấu hình, múi giờ UTC+7, logging ẩn khóa
│   ├── providers/                               # Adapter SSI API v3, khung chờ NEO API, Factory, Smoke Test
│   ├── data/                                    # SQLite WAL, Cleaner, Historical Ingest, Stream Recorder, Export Sample
│   ├── finance/                                 # 4 trụ cột tài chính thuần hàm (Breadth, Liquidity, Volatility, Cashflow)
│   ├── analytics/                               # Hiệu chuẩn 3 năm, Cảnh báo, Chấm điểm Nhịp thị trường, Pipeline
│   └── app/                                     # Ứng dụng Streamlit 4 Tab & biểu đồ Plotly
└── tests/                                       # 31 unit tests offline + kịch bản kiểm chứng thực nghiệm

```

---

## 2. Hướng dẫn cài đặt & Cấu hình môi trường (Windows PowerShell)

#### Bước 1: Tạo môi trường ảo .venv và cài đặt thư viện
PowerShell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt

#### Bước 2: Cấu hình tệp .env
Sao chép .env.example thành .env tại thư mục gốc và điền thông tin xác thực của bạn (tuyệt đối không đưa .env lên Git):
PowerShell
Copy-Item .env.example .env
Chạy bằng SSI FastConnect API v3 (mặc định đã kiểm chứng đầy đủ):

Đoạn mã
DATA_PROVIDER=ssi
SSI_CONSUMER_ID=<api_key_cua_ban>
SSI_CONSUMER_SECRET=<api_secret_cua_ban>
SSI_REST_URL=[https://api.ssi.com.vn](https://api.ssi.com.vn)
SSI_STREAM_URL=wss://stream.ssi.com.vn/ws/v3

Chuyển đổi sang VPBankS NEO API khi được cấp quyền & duyệt IP whitelist:Chỉ cần điền NEO_API_KEY, NEO_API_SECRET, NEO_BASE_URL, NEO_WS_URL trong .env và đổi DATA_PROVIDER=neo (toàn bộ tầng lưu trữ, tài chính, phân tích và giao diện giữ nguyên không cần sửa).

---
## 3. Danh sách lệnh vận hành từng bước
Đảm bảo môi trường (.venv) đang được kích hoạt tại thư mục gốc dự án:
1. Kiểm tra cấu hình & che khóa bí mật:
PowerShell
python -m src.config
2. Kiểm thử kết nối trực tiếp SSI API v3 (REST & WebSocket 15 giây):
PowerShell 
python -m src.providers.smoke_test_ssi
python -m src.providers.smoke_test_ssi --stream --seconds 15
3. Thu thập & nạp dữ liệu lịch sử vào SQLite (data/market_pulse.db):

PowerShell

#Kiểm thử nhanh pipeline (10 ngày gần nhất)
python -m src.data.ingest_historical --mode smoke

#Nạp đầy đủ Phương án A (VNINDEX + Core 30 đủ 3 năm & nối tiếp; ~395 CP HOSE 30 ngày gần nhất; hỗ trợ resumable)
python -m src.data.ingest_historical --mode full

#Cập nhật nối tiếp các phiên giao dịch mới
python -m src.data.ingest_historical --mode update

#Xem bảng tóm tắt trạng thái SQLite (không gọi API)
python -m src.data.ingest_historical --summary

4. Ghi luồng WebSocket thời gian thực trong phiên giao dịch HOSE (09:00–11:30 & 13:00–15:00):

PowerShell
#Ghi thử 60 giây (hoặc đặt --duration 0 để ghi liên tục đến khi nhấn Ctrl+C)
python -m src.data.stream_recorder --duration 60

5. Chạy phân tích Nhịp thị trường, hiệu chuẩn 3 năm & xuất kết quả mẫu:
PowerShell
python -m src.analytics.pipeline
python -m src.data.export_sample

6. Khởi chạy giao diện bảng điều khiển tương tác (Streamlit + Plotly):
PowerShell
streamlit run src/app/main.py
(Ứng dụng tự động hỗ trợ chế độ mẫu SAMPLE_FALLBACK từ data_sample/ nếu chạy trên máy chưa có data/market_pulse.db hoặc chưa cấu hình khóa API).

7. Chạy bộ kiểm thử tự động (pytest — 100% offline) & kiểm chứng thực nghiệm:
PowerShell
pytest -v
python -m tests.verify_and_crosscheck

---

# 4. Cơ sở dữ liệu SQLite (6 bảng) & Bộ mẫu tái lập data_sample/
Cơ sở dữ liệu data/market_pulse.db vận hành ở chế độ WAL (PRAGMA journal_mode=WAL), chuẩn hóa 100% mốc thời gian về Asia/Ho_Chi_Minh (+07:00):
STT,Tên bảng,Mô tả & Quy mô thực nghiệm
1,securities_master,947 mã HOSE (tách rõ 395 cổ phiếu thường HOSE và 30 mã trụ Core 30).
2,index_daily,757 phiên VNINDEX sạch (2023-11-01 → 2026-11-27: 738 phiên nền + 19 phiên ngoài mẫu).
3,stock_daily,~30.132 dòng giá cuối ngày (Core 30 phủ đủ 3 năm + nối tiếp; ~391 CP HOSE phủ 30 ngày gần nhất).
4,foreign_flow_daily,~29.840 dòng giao dịch khối ngoại & dòng tiền vào/ra mã tăng/giảm.
5,intraday_stream_events,"Sự kiện WebSocket nội phiên (index_summary, stock_trade, stock_quote, foreign_room), khử trùng bằng payload_hash."
6,ingestion_runs,"Nhật ký kiểm soát chất lượng từng đợt nạp (số bản ghi nhận, hợp lệ, lưu, loại bỏ, trùng lặp)."

Thư mục data_sample/ chứa bộ dữ liệu mẫu thật đã làm sạch (securities_master_sample.csv, index_daily_sample.csv, stock_daily_sample.csv, foreign_flow_daily_sample.csv, intraday_stream_sample.csv, market_pulse_daily_sample.csv, baseline_calibration.json, sample_metadata.json) giúp giảng viên chấm bài chạy thử sản phẩm độc lập không cần khóa API.

---

# 5. Giới hạn đã biết
Nguồn dữ liệu API: Đang vận hành thực nghiệm đầy đủ bằng SSI FastConnect API v3; khung NEOProvider cho VPBankS NEO API đã sẵn sàng nhưng đang chờ bộ phận kỹ thuật VPBankS duyệt quyền truy cập và cấu hình IP whitelist.

Thiên lệch sống sót (Survivorship Bias): Chuỗi thời gian 3 năm của Trụ cột Dòng tiền sử dụng rổ 30 mã trụ niêm yết hiện hành (Core 30) để giữ đồng nhất quy mô mẫu, chưa phản ánh lịch sử thay đổi thành phần rổ VN30 qua từng kỳ cơ cấu.

Phạm vi WebSocket nội phiên: stream_recorder.py lắng nghe mặc định 32 topics (VNINDEX + Top 10 mã thanh khoản); thanh khoản nội phiên là giá trị lũy kế chưa chốt EOD và kênh indexsummary không phát giá cao/thấp nội phiên.

Diễn giải Trụ cột Thanh khoản: liquidity_confirm_score phản ánh thanh khoản gắn chiều giá (phân biệt bùng nổ cầu vs phân phối/bán tháo), nên giao diện hiển thị song song với liquidity_intensity_score (cường độ thanh khoản thuần so với MA20) để người dùng có cái nhìn đầy đủ.

---