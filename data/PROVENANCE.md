# Nguồn dữ liệu (dùng thống nhất cho Lab 1-4)

| Mục | Nội dung |
|---|---|
| Phương án | A: dữ liệu **mô phỏng** có sẵn trong ADM_Local_Spark_Starter |
| Đường dẫn | `data/raw/hour.csv` |
| Cách tạo | `scripts/generate_data.py`, seed 2026 |
| Phạm vi | Theo giờ, 2011-01-01 đến 2012-12-31 |
| Kích thước | 17.544 dòng dữ liệu (không tính header), 17 cột, kết thúc dòng CRLF |
| Ngày nhận | 2026-12-25, từ gói Starter của học phần INT4332 |
| Giấy phép | Gói Starter không công bố giấy phép riêng; dữ liệu do mã sinh ra, dùng cho mục đích học tập |
| SHA-256 | `82d75562815c6f1f1be4c8e254bcb7182317bb34bde8dbeb770aba7c452b57c8` |
| Thay đổi đã thực hiện | Không sửa tệp |

Kiểm chứng ngày 2026-12-25: chạy lại `generate_data.py` vào một thư mục trống cho tệp có đúng SHA-256 trên.

Đây không phải dữ liệu quan sát. Không suy rộng kết quả thành kết luận về người thuê xe thật. Schema mô phỏng theo
UCI Bike Sharing: Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository.
DOI: 10.24432/C5W894 (CC BY 4.0). Mã hóa `season` trong dữ liệu mô phỏng (1 = tháng 12, 1, 2) có thể khác UCI.
