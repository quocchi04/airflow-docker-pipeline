# 🚀 Airflow Data Pipeline — Weather & Crypto

**Hệ thống điều phối và nạp dữ liệu thời tiết, giá tiền điện tử vào PostgreSQL bằng Apache Airflow và Docker Compose.**

Dự án gồm hai pipeline: lấy dữ liệu thời tiết TP.HCM từ Open-Meteo API và đọc các snapshot giá coin đã có trên Amazon S3. Dữ liệu được xử lý bằng Pandas, bổ sung metadata và lưu vào lớp `raw` của Data Warehouse để phục vụ truy vấn, phân tích sau này.

![Airflow Version](https://img.shields.io/badge/Airflow-3.3.2-blue)
![Python Version](https://img.shields.io/badge/Python-3.14.4-blue)

## 📑 Mục lục

- [Tính năng nổi bật](#features)
- [Tech Stack & phiên bản](#tech-stack)
- [Cấu trúc dự án](#project-structure)
- [Luồng hoạt động](#workflow)
- [Cài đặt & sử dụng](#getting-started)
- [Tùy chỉnh và vận hành](#operations)

<a id="features"></a>
## 🌟 Tính năng nổi bật

- **Thu thập thời tiết:** Lấy nhiệt độ, độ ẩm và tốc độ gió tại TP.HCM; nạp tăng dần theo trường `time`.
- **Nạp S3 theo ngày:** Đọc snapshot CSV trong partition `collected_date=YYYY-MM-DD` và ghi vào `raw.coin_prices`.
- **Chạy lại partition:** Xóa dữ liệu coin của ngày được chọn rồi nạp lại trong cùng một transaction, đồng thời cập nhật log từng file.
- **Theo dõi nguồn dữ liệu:** Bổ sung `snapshot_ts`, `source_file`, `collected_date`, `execution_time`; lưu số dòng từng file vào `raw.s3_file_log`.
- **Điều phối bằng Airflow:** Quản lý lịch chạy, retry, log và trạng thái task qua giao diện web.
- **Triển khai với Docker Compose:** Cấu hình giới hạn tài nguyên phù hợp để chạy thử trên máy cá nhân.

<a id="tech-stack"></a>
## 🛠 Tech Stack & phiên bản

| Thành phần | Công nghệ sử dụng |
| :--- | :--- |
| Điều phối | Apache Airflow 3.3.2 |
| Ngôn ngữ | Python |
| Executor | `LocalExecutor` |
| Cơ sở dữ liệu | PostgreSQL, image `postgres:16` |
| Xử lý dữ liệu | Pandas, SQLAlchemy, `psycopg2-binary` |
| Kết nối API | Requests |
| Kết nối Amazon S3 | `S3Hook` từ Amazon provider của Airflow |
| Đóng gói | Docker, Docker Compose |

**Các quy ước chính:**
- DAG tập trung vào điều phối: Logic lấy dữ liệu, xử lý và ghi vào DWH được đặt trong `scripts/services/`; các tiện ích dùng chung nằm trong `scripts/utils/`.
- Import các module xử lý nặng bên trong hàm `@tack`: hạn chế tải thư viện khi Airflow phân tích file DAG.
- Mỗi DAG bắt đầu bằng một `init_context` trả về dictionary chứa ngày xử lý và thông tin thực thi, truyền cho các tác vụ tiếp theo qua XCom.
- Thống nhất `catchup=False` và `max_active_runs=1`: Airflow không tự động chạy bù các kỳ trong quá khứ và chỉ cho phép một DAG run hoạt động tại một thời điểm cho mỗi DAG.

<a id="project-structure"></a>
## 📁 Cấu trúc dự án

```text
airflow-docker-pipeline/
├── dags/
│   ├── daily_ingestion.py           # DAG API thời tiết
│   └── s3_daily_ingestion.py        # DAG S3
├── scripts/
│   ├── configs/
│   │   ├── api_daily_ingestion.json
│   │   └── s3_daily_ingestion.json
│   ├── services/
│   │   ├── load_data.py             # API, full load, incremental load, upsert
│   │   └── s3_load.py               # Đọc S3, nạp partition và ghi log
│   └── utils/
│       ├── db_utils.py              # Kết nối DWH và tiện ích bảng
│       ├── default_args.py          # Retry, timeout, tag dùng chung
├── postgres-init/
│   └── init-dwh.sql                 # Tạo DWH, schema và các bảng coin
├── logs/                           # Log Airflow, tạo khi chạy
├── plugins/                        # Thư mục plugin, tạo khi chạy
├── .env                            # Cấu hình local, không commit
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.MD
```

<a id="workflow"></a>
## 🔄 Luồng hoạt động

```mermaid
flowchart LR
    API[Open-Meteo API] --> W[daily_ingestion]
    W --> WT[(dwh.raw.weather_hcmc)]
    S3[Amazon S3: snapshot CSV theo ngày] --> C[coin_daily_ingestion]
    C --> CT[(dwh.raw.coin_prices)]
    C --> LOG[(dwh.raw.s3_file_log)]
    WT --> SQL[Truy vấn qua SQL / DataGrip]
    CT --> SQL
```

### 1. Pipeline thời tiết — `daily_ingestion`

1. Đọc `scripts/configs/api_daily_ingestion.json`.
2. Xác định ngày nghiệp vụ từ `logical_date`, quy đổi sang giờ Việt Nam; nếu không có thì dùng ngày thực thi.
3. Gọi Open-Meteo, lấy dữ liệu `current` và so sánh timestamp với `MAX(time)` trong bảng đích.
4. Chuẩn hóa tên cột, chuyển timestamp sang `Asia/Ho_Chi_Minh` và thêm `execution_time`.
5. Với bảng trống, insert dữ liệu đầu tiên; khi đã có watermark, dùng upsert theo khóa `time`.

Cấu hình hiện tại dùng `incremental`, `catchup=False`. Mã nguồn cũng có chế độ `full_load`: xóa toàn bộ dữ liệu bảng đích trước khi ghi snapshot mới. Nhánh backfill thời tiết yêu cầu API trả được dữ liệu hourly của ngày cần bù, rồi chọn bản ghi lúc 07:00 giờ Việt Nam; phạm vi ngày có thể truy xuất phụ thuộc endpoint API.

### 2. Pipeline giá coin — `coin_daily_ingestion`

1. Đọc `scripts/configs/s3_daily_ingestion.json`.
2. Chọn ngày partition: ưu tiên tham số `collected_date` khi trigger thủ công; nếu không có, lấy ngày UTC của `logical_date`; nếu thiếu cả hai thì dùng ngày UTC hôm trước.
3. Liệt kê và đọc file theo cấu trúc:

   ```text
   s3://coin-price-lake/coin_prices/collected_date=YYYY-MM-DD/snapshot-YYYYMMDDTHHMMSSZ.csv
   ```

4. Gộp CSV, chuyển tên cột về chữ thường và bổ sung metadata; chỉ giữ các cột có trong bảng đích.
5. Trong một transaction, xóa dữ liệu và log của partition cũ rồi ghi lại vào `raw.coin_prices`, `raw.s3_file_log`.

Ngày partition và timestamp trong tên file đều theo **UTC**. Pipeline kỳ vọng 24 snapshot/ngày: không có file thì báo lỗi; có ít hơn 24 file thì ghi cảnh báo và vẫn nạp các file tìm được. Tên file phải kết thúc bằng `snapshot-YYYYMMDDTHHMMSSZ.csv`.

<a id="getting-started"></a>
## 🚀 Cài đặt & sử dụng

### 1. Yêu cầu

- Docker Engine hoặc Docker Desktop, kèm Docker Compose v2.
- Nếu dùng Windows: bật WSL2 và WSL Integration trong Docker Desktop.
- Để chạy DAG coin: bucket có snapshot đúng cấu trúc và credential AWS được cấp quyền `s3:ListBucket`, `s3:GetObject` cho bucket/prefix tương ứng.

Không cần cài Python local để chạy stack Docker. Dependency được cài từ `requirements.txt` khi build image.

### 2. Clone repository

```bash
git clone https://github.com/quocchi04/airflow-docker-pipeline.git
cd airflow-docker-pipeline
docker --version
docker compose version
```

### 3. Tạo file `.env`

Tạo `.env` tại thư mục gốc, thay các giá trị mẫu bằng cấu hình của bạn:

```dotenv
AIRFLOW_UID=1000

# DWH chạy trong cùng Docker Compose
DWH_HOST=postgres
DWH_PORT=5432
DWH_USER=airflow
DWH_PASSWORD=airflow
DWH_DB=dwh

# AWS dùng cho DAG S3
AWS_ACCESS_KEY_ID=<your_access_key_id>
AWS_SECRET_ACCESS_KEY=<your_secret_access_key>
AWS_DEFAULT_REGION=ap-southeast-1

# Tài khoản giao diện Airflow, tạo trong bước init
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=<your_local_airflow_password>
AIRFLOW__API_AUTH__JWT_SECRET=<replace_with_a_long_random_secret>
```

### 4. Build và khởi động

```bash
mkdir -p logs plugins
docker compose config -q
docker compose build
docker compose up airflow-init
docker compose up
```

Truy cập **http://localhost:8080** và đăng nhập bằng tài khoản đã đặt trong `.env`. 

<a id="operations"></a>
## ⚙️ Tùy chỉnh và vận hành

### Chạy và dừng stack

Khởi động stack ở chế độ foreground để xem log trực tiếp:

```bash
docker compose up
```
Nhấn Ctrl+C để dừng. Hoặc mở terminal khác và chạy:

```bash
docker compose down
```
Để tạo lại các container và khởi động stack:
```bash
docker compose down
docker compose up
```
Database được lưu trong Docker volume postgres-db-volume. Lệnh docker compose down giữ nguyên dữ liệu; docker compose down -v sẽ xóa volume và dữ liệu database.

### Kết nối PostgreSQL từ DataGrip

| Trường | Giá trị khi dùng DWH trong Compose |
| :--- | :--- |
| Host | `localhost` |
| Port | `5433` |
| User | `airflow` |
| Password | `airflow` |
| Database | `dwh` |

Chọn **Test Connection**, sau đó mở schema `raw`. PostgreSQL chỉ publish qua `127.0.0.1:5433` trên máy host. DataGrip là công cụ truy vấn; dữ liệu vẫn lưu trong volume PostgreSQL.

### Windows/WSL2 với máy 8-16 GB RAM

Có thể cấu hình `%UserProfile%\.wslconfig`:

```ini
[wsl2]
memory=5GB
swap=2GB
processors=2
```
Cấu hình trên chỉ mang tính tham khảo. Bạn có thể điều chỉnh giới hạn RAM, swap và số bộ xử lý tùy theo cấu hình máy và tài nguyên cần dành cho Windows cùng các ứng dụng khác.
