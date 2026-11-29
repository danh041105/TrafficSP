# Tên bài tập lớn: Xây dựng Data Lakehouse cho phân tích và dự báo trạng thái giao thông đô thị từ dữ liệu IoT


Môn **Kho dữ liệu (DAE 1408)** – Học viện Công nghệ Bưu chính Viễn thông
Giảng viên hướng dẫn: **TS. Nguyễn Thị Thu Hiên** · Nhóm đề tài **T1** · Nhóm lớp **02**

# Thành viên tham gia

| STT | Họ và tên | MSSV | Vai trò | Công việc chính |
|---|---|---|---|---|
| 1 | Nguyễn Duy Anh | B23DCKD002 | Nhóm trưởng | Xây dựng kiến trúc hệ thống, xây dựng luồng xử lý batch, điều phối nhóm |
| 2 | Trần Bách | B23DCKD007 | Thành viên | Mô hình hoá dữ liệu (Gold), kiểm thử luồng dữ liệu |
| 3 | Nguyễn Quang Khải | B23DCKD032 | Thành viên | Xây dựng luồng xử lý streaming (Speed Layer), xây dựng và tích hợp mô hình học máy |
| 4 | Nguyễn Tuyết Mai | B23DCKD041 | Thành viên | Dashboard người dùng, dashboard giám sát vận hành |

# Bối cảnh và động lực nghiên cứu
Sự phát triển kinh tế cùng với tốc độ đô thị hóa ngày càng nhanh đã mang lại nhiều thay đổi tích cực trong đời sống con người. Tuy nhiên, đi cùng với sự phát triển đó là những thách thức lớn đối với cơ sở hạ tầng và công tác quản lý đô thị, đặc biệt là trong lĩnh vực giao thông.

Tại các thành phố lớn, nhu cầu di chuyển ngày càng tăng, trong khi khả năng đáp ứng của hệ thống đường bộ còn hạn chế. Điều này khiến ùn tắc giao thông trở thành một vấn đề đáng quan tâm. Trong đó, trạng thái giao thông có những đặc điểm có thể khai thác được như tính chu kỳ theo giờ, theo ngày, sự khác biệt giữa các đoạn đường và ảnh hưởng của điều kiện thời tiết. 

Xét dưới góc độ kinh tế, ùn tắc giao thông làm kéo dài thời gian di chuyển, gia tăng mức tiêu hao nhiên liệu và ảnh hưởng đến năng suất lao động.

Đối với công tác quản lý đô thị, việc nắm bắt được tình hình giao thông, xác định những khu vực có nguy cơ ùn tắc và đưa ra các phương án phù hợp cũng là một yêu cầu cần thiết.

Do đó, quản lý và tối ưu giao thông đô thị là một bài toán lớn, có ý nghĩa cả về kinh tế, xã hội và công nghệ.

# Lý do chọn đề tài
Từ bối cảnh và động lực nghiên cứu kể trên, nhóm sẽ xác định 3 vấn đề chính:

Thứ nhất, tính thời điểm của thông tin, trạng thái giao thông thay đổi liên tục, do đó dữ liệu cần được xử lý với độ trễ thấp để bảo đảm giá trị sử dụng.

Thứ hai, sự khác biệt về thời gian và không gian. Mỗi đoạn đường có đặc điểm lưu thông khác nhau, đồng thời trạng thái giao thông còn thay đổi theo giờ trong ngày, ngày trong tuần và điều kiện thời tiết.

Thứ ba, tính chủ động trong việc khai thác thông tin. Hệ thống không chỉ cần phản ánh những gì đang xảy ra mà còn cần khai thác dữ liệu lịch sử để đưa ra dự báo cho tương lai gần.

Từ những vấn đề đó, nhóm đề xuất xây dựng Data Lakehouse cho phân tích và dự báo trạng thái giao thông đô thị từ dữ liệu IoT hỗ trợ công tác quản lý và tối ưu giao thông đô thị

Về đầu vào, nhóm sử dụng hai nguồn dữ liệu tại thành phố New York trong năm 2025, bao gồm:

- Dữ liệu giao thông từ NYC DOT với hơn 12,7 triệu bản ghi tại 124 đoạn đường thuộc 5 quận.
- Dữ liệu thời tiết từ Open-Meteo với 140.160 bản ghi tại 16 ô lưới thời tiết.

# Sơ đồ kiến trúc hệ thống

![Architecture](./images/data_pipeline_architecture.png)

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| Nguồn dữ liệu | NYC DOT (Parquet), Open-Meteo (JSON) | Tập dữ liệu sử dụng trong bài tập lớn |
| Ingestion | Apache Kafka | Thành phần đóng vai trò trung gian giữa nguồn dữ liệu và các tác vụ xử lý trong Apache Spark|
| Batch Layer | Spark + Iceberg, Airflow | dựng luồng Kafka → Bronze → Silver → Gold, hỗ trợ tính năng batch_state nhằm đồng bộ view của 2 lớp batch và stream |
| Speed Layer | Spark Structured Streaming | xác định trạng thái mới nhất từng đoạn đường + thời tiết|
| Forecast Layer | LightGBM, | Huấn luyện ngoại tuyến, đánh giá walk-forward; suy luận mỗi 5 phút, dự báo 15 phút |
| Lưu trữ | MinIO (S3) + Apache Iceberg | Data Lakehouse |
| Serving Layer | Trino | kết hợp các view của 2 lớp batch và stream, Trino hỗ trợ query lấy dữ liệu qua các view|
| Ứng dụng | FastAPI + React/TypeScript + MapLibre | Dashboard: Tổng quan, Bản đồ, Dự báo, Đánh giá mô hình, Vận hành |
| Giám sát | Prometheus + Grafana | Theo dõi Kafka, Spark và tài nguyên máy |

# Cấu trúc mã nguồn (không tính các file hoặc thư mục có trên .gitignore)
```text
.
├── airflow/dags/
│   ├── trafficsp_ddl.py                 # Tạo các bảng để lưu trữ dữ liệu trên MinIO và Iceberg 
│   ├── trafficsp_lambda_batch.py        # DAG chính của project
│   ├── trafficsp_lambda_batch_demo.py   # Batch dùng để thực hiện demo
│   ├── trafficsp_ml_inference.py        # Suy luận dự báo 15 phút (mỗi 5 phút, theo giờ sự kiện)
├── conf/
│   ├── spark-defaults.conf              # Catalog Iceberg, kết nối MinIO/S3, PrometheusServlet
│   ├── spark/worker_entrypoint.sh
│   ├── trino/                           # Catalog lakehouse (chỉ đọc), quyền truy cập, cache
│   ├── prometheus/prometheus.yml        # Scrape Kafka, Spark, tài nguyên
│   ├── grafana/                         # Provisioning datasource + dashboard Kafka, Spark, System
│   ├── ml/forecast.yaml                 # Cấu hình tập trung của pipeline ML
│   ├── cloudbeaver/data-sources.json
│   ├── airflow.env
│   └── postgres-init.sh                 # Tạo database/role cho Airflow và Iceberg catalog
├── dashboard/
│   ├── api/                             # FastAPI: app.py, trino_client.py, ops_center.py, test_app.py
│   ├── web/                             # React + TypeScript + Vite + MapLibre
│   │   └── src/pages/                   # Overview, MapPage, Forecast, ModelEval, Ops (+ ops/*)
│   └── Dockerfile
├── data/raw/
│   ├── nyc_dot/2025-01 … 2025-12.parquet       # Dữ liệu giao thông 12 tháng
│   └── open_meteo/ecmwf_ifs/ifs_<lat>_<lon>.json  # Thời tiết theo giờ, 16 ô lưới
├── dockerfiles/                         # spark.dockerfile, airflow.dockerfile, producer.dockerfile
├── images/                              # Hình minh hoạ cho README và tài liệu thành phần
├── jobs/
│   ├── common/                          # config, schemas, Spark session, logger, quy tắc thời gian/chất lượng,
│   │                                    #   tổng hợp dùng chung Batch & Speed, lambda_control, trino_http
│   ├── ddl/                             # bronze.py, silver.py, gold.py (+ gold.sql), speed.py
│   ├── batch/
│   │   ├── ingestion/                   # kafka_to_bronze.py
│   │   ├── transformation/              # bronze_to_silver.py, rerun_silver_hours.py, link_location.py, silver_to_gold.py
│   │   ├── gold/                        # plan_batch.py, batch_views.py, dq_checks.py, lambda_handoff.py, verify_serving.py
│   │   ├── maintenance/                 # iceberg_maintenance.py
│   │   └── dashboard/                   # dashboard_queries.sql (truy vấn phân tích trên Gold)
│   ├── stream/                          # speed_layer.py, aggregations.py, run_speed_layer.sh, stop_speed_layer.sh
│   ├── ml/                              # build_dataset, feature_*, splits, train_baselines, train_lightgbm,
│   │                                    #   evaluate, metrics, predict, inference_task, lgbm_numpy, ...
│   ├── serving/                         # trino_views.sql, ml_views.sql, demo_views.py (view serving.v_*)
│   └── tests/                           # Test dạng script assert (làm sạch, Gold, Lambda control, streaming, ML)
├── models/ml/                           # current.json + lgbm-v2-*/ (model.json.gz, manifest, metadata): model đang phục vụ
├── reports/ml/v2/                       # metrics.json, metrics_by_fold.csv, biểu đồ đánh giá
├── scripts/
│   ├── replay_producer.py               # Phát dữ liệu vào Kafka theo phase test | gd1 | gd2
│   ├── replay_source.py, realtime_replay.py, kafka_producer.py
│   ├── demo_replay.py                   # Phiên phát lại kiểm chứng (start | status | stop)
│   ├── benchmark/replay_benchmark.py    # Phát lại có nhiễu (trùng, đến muộn, lệch khoá) để đo hiệu năng
│   ├── ml/                              # train_all.sh, train_remote.sh, run_spark.sh, e2e_inference_check.sh, ...
│   ├── monitoring_demo/                 # Demo giám sát
│   └── configure_cloudbeaver.ps1
├── .gitattributes
└── docker-compose.yml
```

# Các thành phần chính trong dự án
| Thư mục | Tài liệu | Nội dung |
|---|---|---|
| `jobs/batch/ingestion` | [Batch – Ingestion] | Đọc Kafka theo checkpoint offset, ghi dữ liệu thoeo lô vào lớp Bronze |
| `jobs/batch/transformation` | [Batch – Transformation] | Bronze → Silver (làm sạch dữ liệu, chuẩn hóa giờ, ghi lại quá trình chuyển đổi giữa các tầng với các schema audit và quarantine), Silver → Gold |
| `jobs/stream` | [Speed Layer]| 3 luồng streaming: `speed_5min`, `speed_latest`, `speed_weather` |
| `jobs/ml` | [Forecast Layer]| Xây dựng tập dữ liệu, đặc trưng, mô hình dự đoán trạng thái giao thông |

# Hướng dẫn chạy    
## 1. Tạo file `.env`
```powershell
git clone https://github.com/danh041105/TrafficSP.git


Tạo file `.env` ở thư mục gốc (cùng cấp với `docker-compose.yml`) rồi điền giá trị của bạn:

```dotenv
# cấu hình đăng nhập minio
MINIO_ROOT_USER=admin
MINIO_ROOT_PASSWORD=doi_mat_khau_nay

# cấu hình đăng nhập grafana
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=doi_mat_khau_nay

# cấu hình đăng nhập clickhouse
CLICKHOUSE_USER=admin
CLICKHOUSE_PASSWORD=doi_mat_khau_nay

# cấu hình đăng nhập postgres_db cho airflow và iceberg catalog
POSTGRES_USER=postgres
POSTGRES_PASSWORD=doi_mat_khau_nay
AIRFLOW_DB_PASSWORD=doi_mat_khau_nay
ICEBERG_DB_PASSWORD=iceberg

# cấu hình airflow
AIRFLOW_FERNET_KEY=<sinh theo mục 2>
AIRFLOW_JWT_SECRET=<sinh theo mục 2>
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=doi_mat_khau_nay
AIRFLOW_UID=50000
```

## 2. Sinh `AIRFLOW_FERNET_KEY` và `AIRFLOW_JWT_SECRET`

```bash
# AIRFLOW_FERNET_KEY: 32 byte ngẫu nhiên, mã hoá base64 url-safe
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"

# AIRFLOW_JWT_SECRET
python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Dán kết quả vào `.env`, không có dấu nháy.

## 4. File license MinIO

Image `quay.io/minio/aistor/minio` cần file license. Đặt file `minio.license` ở thư mục gốc, cùng cấp với `docker-compose.yml`.
Cách tạo minio.license thì lên web minio --> chọn download --> chọn request lincense key --> và chọn mục free 

## 6. Kiểm tra cấu hình và chạy

Kiểm tra xem các biến đã được đọc đủ chưa:

```bash
docker compose config
```

Nếu có biến chưa khai báo trong `.env`, Compose sẽ cảnh báo `The "XXX" variable is not set`.

Build image và chạy:
```bash
docker compose up -d --build
```

Kiểm tra các image trên docker: 
docker ps

## 7. Tạo các bảng trên MinIO + Iceberg
Mở Airflow http://localhost:8080 và chạy dag ```init_lakehouse_tables``` để thực hiện tạo các schema cho các lớp Bronze, Silver, Gold, Speed

check xem có bao nhiêu namespace
```bash
docker exec -it traffic-spark-master /opt/spark/bin/pyspark
spark.sql(“SHOW NAMESPACES IN lakehouse”).show()
```

## 6. Nạp dữ liệu lịch sử (giai đoạn 1: tháng 1–9/2025)

```bash
docker compose run --rm producer python scripts/replay_producer.py --phase gd1. 
docker exec -it traffic-aiflow-scheduler spark-submit /opt/spark/jobs/batch/transformation/bronze_to_silver.py --start-date 2025-01-01 --end-date 2025-09-30 
docker exec -it traffic-aiflow-scheduler spark-submit /opt/spark/jobs/batch/transformation/silver_to_gold.py --start-date 2025-01-01 --end-date 2025-09-30 --baseline-start-date 2025-01-01 --baseline-end-date 2025-09-30"
```

## 7. Chạy phát lại dữ liệu streaming (giai đoạn 2: tháng 10–12/2025)

**Bước 1.** Bật Speed Layer trước khi phát dữ liệu. Speed Layer chạy liên tục

```bash
docker exec -d traffic-spark-master bash /opt/spark/jobs/stream/run_speed_layer.sh --starting-offsets latest --trigger "30 seconds"
```

**Bước 2.** Bật các DAG (lượt chạy đầu của `trafficsp_lambda_batch`):
Mở Airflow http://localhost:8080 vào trigger 2 dag trafficsp_lambda_batch và trafficsp_ml_inference

**Bước 3.** Phát dữ liệu theo đồng hồ mô phỏng.

```bash
docker compose run --rm producer python scripts/replay_producer.py --phase gd2 --speedup 4 --weather-delay-min 0
```

**Bước 4.** Tạo view dự báo sau khi `trafficsp_ml_inference` đã chạy thành công ít nhất một lần (lượt đó tạo bảng `ml.traffic_forecast_15m`):

```bash
docker exec traffic-trino trino --catalog lakehouse --file /opt/trino-sql/ml_views.sql
```

## 8. Demo dữ liệu với ngày 18/12/2025 
```bash
python scripts/demo_replay.py start --start 2025-12-18T12:00 --end 2025-12-18T15:00 --speedup 4
python scripts/demo_replay.py status     # xem tiến độ ở terminal khác
python scripts/demo_replay.py stop       # BẮT BUỘC chạy khi xong
```

Mỗi lúc chỉ chạy một phiên: `stop` phiên cũ rồi mới `start` phiên mới, nếu không máy sẽ hết RAM.

# 9. Mở giao diện Dashboard
chạy cách lệnh:
```bash
cd dashboard/web
npm ci           
npm run build 
cd ../..
docker compose restart dashboard  
```

## 10. Địa chỉ giao diện

| Giao diện | Địa chỉ |
|---|---|
| Dashboard TrafficSP | http://localhost:8095 |
| Airflow | http://localhost:8080 |
| Grafana | http://localhost:3001 |
| Prometheus | http://localhost:9090 |
| Spark Master / Spark UI job / Speed Layer UI | http://localhost:8090 / http://localhost:4040 / http://localhost:4041 |
| MinIO Console | http://localhost:9001 |
| Kafka UI | http://localhost:8085 |
| CloudBeaver | http://localhost:8978 |
| Trino | `localhost:8088` |