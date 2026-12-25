# ADM-2026-B26CHHT083

Bài thực hành học phần **INT4332 - Khai phá dữ liệu nâng cao** (PTIT). Học viên: Nguyễn Hoàng Phúc, B26CHHT083.

Bài toán xuyên suốt 4 Lab: dự báo nhu cầu thuê xe đạp theo giờ (`cnt`) bằng Apache Spark chạy local.

## Môi trường đã chạy
Ubuntu 26.04 LTS trên WSL2 (Windows 11), Python 3.11.16, Temurin JDK 17.0.21.1, PySpark 4.3.0, `local[2]`.
Starter ghim PySpark 3.5.10; repo này dùng 4.3.0 và pandas 2.3.3 (xem `requirements.txt`).
Script Lab 2-4 của Starter chưa được chạy thử trên 4.3.0.

## Cài đặt và chạy Lab 1
```bash
export JAVA_HOME=/duong/dan/jdk-17
export PATH=$JAVA_HOME/bin:$PATH
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/lab1_smoke.py        # reports/lab1_environment.json
.venv/bin/python scripts/lab1_explore.py      # schema, 10 dòng, thống kê mô tả
.venv/bin/python scripts/lab1_checks.py       # kiểm tra nhất quán dữ liệu
.venv/bin/python scripts/lab1_e1_parallel.py  # E1: local[1] so với local[2]
.venv/bin/python scripts/lab1_e2_query.py     # E2: nhu cầu theo giờ, ngày làm việc
```
Trên Windows thay `.venv/bin/python` bằng `.\.venv\Scripts\python.exe` (chưa kiểm thử trên Windows thuần).

## Kết quả Lab 1
| Hạng mục | Kết quả |
|---|---|
| Smoke test | 10.000 dòng, 5 nhóm × 2.000, 2 phân vùng |
| Thay đổi thử nghiệm | 10 nhóm × 1.000 (đã khôi phục mã gốc) |
| Dữ liệu | 17.544 dòng, 17 cột, không có ô trống, `cnt = casual + registered` ở mọi dòng |
| E1 (50 triệu dòng, median) | local[1] 1,558 s; local[2] 0,884 s; nhanh hơn 1,76 lần |
| E2 | Trung bình cao nhất lúc 18h (258,98 lượt/giờ); khớp Python thuần cả 24 giờ |

Báo cáo và minh chứng: `reports/lab1/`.

## Dữ liệu
`data/raw/hour.csv` là dữ liệu **mô phỏng** (seed 2026). Chi tiết: `data/PROVENANCE.md`.

## Hạn chế
- Chạy một máy; `local[2]` không phải cluster.
- Đỉnh giờ 7, 8, 17, 18 ở E2 do quy tắc sinh dữ liệu cài sẵn, không phải phát hiện thực tế.
- E1 đo trên WSL2, thời gian dao động theo tải của máy.

## Phần đóng góp
- **Có sẵn (giảng viên):** `common.py`, `lab1_smoke.py`, `generate_data.py`, các script Lab 2-4, `hour.csv`, `SUBMISSION_GUIDE.md`.
- **Mã trong hướng dẫn Lab 1:** `lab1_explore.py`.
- **AI hỗ trợ (ChatGPT):** Cung cấp suy luận và kiến thức bổ sung giúp bổ trợ cho bài giảng, hỗ trợ debug trong quá 
  trình cài đặt.
- **Học viên:** Sử dụng phiên bản mới nhất Apache Spark.
Viết code.
Thiết kế thí nghiệm E1, E2.
Chạy thử, kiểm chứng kết quả.
Phân tích dữ liệu và rò rỉ dữ liệu.
Viết báo cáo, nhận xét và kết luận.
