# PHẦN 6 — BÁO CÁO KIỂM CHỨNG THỰC NGHIỆM & KHUNG ĐỐI CHIẾU CHÉO

- **Thời điểm kiểm chứng (UTC+7):** `2026-11-29T23:29:58+07:00`
- **Sinh viên:** Huỳnh Hoàng Huyên | **MSSV:** `K224141664` | **Lớp HP:** `261BFF401101`
- **Nguồn kiểm định:** Cơ sở dữ liệu cục bộ `data/market_pulse.db` (chế độ chỉ đọc — không chứa khóa API hay IP).

## 1. Kiểm định chất lượng & tính nhất quán dữ liệu (`index_daily` & `ingestion_runs`)

- Tổng số phiên `VNINDEX` trong `index_daily`: **757** phiên.
- Tỷ lệ chuẩn múi giờ `Asia/Ho_Chi_Minh (+07:00)`: **757/757** (100%).
- Số bản ghi lỗi `index_value <= 0` còn lọt vào DB: **0**.
- Số bản ghi lỗi `index_high < index_low` còn lọt vào DB: **0**.
- Các đợt nạp dữ liệu ghi nhận trong `ingestion_runs` (bao gồm 8 bản ghi `negative_index_price` ở đợt `full_index_3y` đã được bộ lọc loại bỏ tự động):

| Run ID | Thời điểm (UTC+7) | Loại đợt nạp | Trạng thái | Nhận | Hợp lệ | Đã lưu | Loại bỏ | Trùng |
|---:|---|---|---|---:|---:|---:|---:|---:|
| #11 | `2026-11-27T16:06:43+07:00` | `update_hose_incremental` | `success` | 1075 | 1075 | 1075 | 0 | 0 |
| #10 | `2026-11-27T16:06:41+07:00` | `update_index_incremental` | `success` | 3 | 3 | 3 | 0 | 0 |
| #9 | `2026-11-27T16:06:40+07:00` | `securities_master` | `success` | 947 | 947 | 947 | 0 | 0 |
| #8 | `2026-11-27T15:24:20+07:00` | `full_hose_all_30d` | `success` | 7210 | 7210 | 7210 | 0 | 0 |
| #7 | `2026-11-27T15:14:18+07:00` | `full_core30_3y` | `success` | 22922 | 22922 | 22922 | 0 | 0 |
| #6 | `2026-11-27T15:07:34+07:00` | `full_index_3y` | `success` | 764 | 756 | 756 | 8 | 0 |
| #5 | `2026-11-27T15:07:32+07:00` | `securities_master` | `success` | 947 | 947 | 947 | 0 | 0 |
| #4 | `2026-11-27T15:07:07+07:00` | `stream_recorder` | `success` | 12 | 11 | 8 | 1 | 3 |

## 2. Kiểm định phân tách In-Sample (Nền 3 năm) vs Out-of-Sample

- **Tập nền cố định (`BASELINE_3Y`):** `2023-11-01` → `2026-11-01` (**738** phiên).
- **Tập ngoài mẫu (`OUT_OF_SAMPLE`):** từ `2026-11-02` → `2026-11-27` (**19** phiên).

| Trạng thái (Regime) | Nền 3Y (phiên) | Nền 3Y (%) | Ngoài mẫu (phiên) | Ngoài mẫu (%) |
|---|---:|---:|---:|---:|
| Hưng phấn / Mở rộng mạnh | 123 | 16.67% | 3 | 15.79% |
| Tích cực | 184 | 24.93% | 2 | 10.53% |
| Trung tính / Giằng co | 194 | 26.29% | 3 | 15.79% |
| Thận trọng | 131 | 17.75% | 7 | 36.84% |
| Rủi ro cao / Phòng thủ | 106 | 14.36% | 4 | 21.05% |

**Hai phiên cực trị điển hình trong tập Ngoài mẫu (Out-of-Sample):**
- **Phiên điểm thấp nhất:** `2026-11-26` — VN-Index `1,629.68` (`-3.42%`), Điểm Nhịp **`4.10/100`** (*Rủi ro cao / Phòng thủ*).
- **Phiên điểm cao nhất:** `2026-11-10` — VN-Index `1,743.07` (`+1.68%`), Điểm Nhịp **`84.53/100`** (*Hưng phấn / Mở rộng mạnh*).

## 3. Kết quả kiểm thử kịch bản lỗi tự động (Fault-Injection Summary)

| Kịch bản kiểm thử | Kết quả kỳ vọng | Trạng thái | Ghi chú thực tế |
|---|---|---|---|
| Gọi `NEOProvider().health_check()` khi chưa cấu hình NEO API | Ném `ProviderNotImplementedError` kèm thông báo chuyển nguồn | **PASS** | Ném đúng ngoại lệ chuẩn, không crash hệ thống. |
| Bơm bản ghi giả lập `index_value = -10.0` vào `clean_index_records` | Loại bỏ 100% (`valid=0, dropped=1`) | **PASS** | valid=0, dropped=1, reasons={'invalid_index_value': 1} |
| Truyền DataFrame rỗng vào `compute_breadth_indicators` | Trả về DataFrame rỗng có đủ cột chuẩn, không crash | **PASS** | Số cột trả về: 11 |

## 4. Khung Bảng Đối chiếu chéo 5 phiên giao dịch gần nhất (Dùng cho Mục 7 Báo cáo)

*(Số liệu hệ thống được trích xuất tự động từ `data/market_pulse.db`; sinh viên điền đối chiếu độc lập từ cổng HOSE / CafeF / Vietstock vào 3 cột cuối).* 

| Ngày | VN-Index đóng cửa (Hệ thống) | % Thay đổi (Hệ thống) | GTGD khớp lệnh (tỷ VNĐ) | Tăng / Giảm / Đứng | Nguồn đối chiếu (HOSE / CafeF / Vietstock) | Sai lệch | Ghi chú / Kết luận |
|---|---:|---:|---:|---|---|---|---|
| `2026-11-20` | 1,688.79 | -0.05% | 10,681.1 | 91 / 206 / 65 | *(Điền nguồn)* | *(Điền)* | *(Khớp / Giải thích)* |
| `2026-11-23` | 1,697.14 | +0.49% | 8,651.2 | 162 / 127 / 68 | *(Điền nguồn)* | *(Điền)* | *(Khớp / Giải thích)* |
| `2026-11-25` | 1,687.45 | -0.57% | 8,446.3 | 84 / 227 / 53 | *(Điền nguồn)* | *(Điền)* | *(Khớp / Giải thích)* |
| `2026-11-26` | 1,629.68 | -3.42% | 13,479.0 | 40 / 273 / 34 | *(Điền nguồn)* | *(Điền)* | *(Khớp / Giải thích)* |
| `2026-11-27` | 1,653.90 | +1.49% | 9,194.6 | 208 / 83 / 59 | *(Điền nguồn)* | *(Điền)* | *(Khớp / Giải thích)* |
