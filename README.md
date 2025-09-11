Xây dựng pipeline xử lý log dạng apache với Lambda Architecture & Data Lakehouse
1. Kiến trúc tổng quan
<img width="1012" height="627" alt="image" src="https://github.com/user-attachments/assets/b42a88d4-e2cd-4154-9d8a-e3ae1e3fff01" />
2. Triển khai
2.1 Ingestion Layer
   - Dữ liệu lấy từ https://www.kaggle.com/datasets/eliasdabbas/web-server-access-logs?utm_source=chatgpt.com, bao gồm 10 triệu bản ghi logs từ "An Iranian ecommerce website zanbil.ir". Nội dung "This contains a lot of insights on website visitors, behavior, crawlers accessing the site, business insights, security issues, and more"
   - File raw log sẽ được thu thập và xử lý về dạng có cấu trúc cơ bản qua Nifi
   - <img width="1418" height="507" alt="image" src="https://github.com/user-attachments/assets/8097bab1-bf56-4701-a557-6f318f44f6e1" />
   - Dữ liệu khi gửi tới kafka có mẫu như sau:<img width="1039" height="551" alt="image" src="https://github.com/user-attachments/assets/1d09fa7e-69ab-4607-abd2-48ca71d7d3f7" />

2.2 Speed Layer
- Sử dụng SparkStreaming thực hiện đồng thời xử lý dữ liệu real-time gửi tới Elasticsearch và ghi dữ liệu từ luồng Kafka vào Hdfs phục vụ cho xử lý batch
2.3 Batch Layer
- Sử dụng SparkSql clean, transform mỗi ngày thu được dữ liệu sạch phục vụ cho truy vấn
- Sử dụng HDFS kết hợp với HiveMetastore + Iceberg để xây DataLakehouse
- Sử dụng Trino để Query phục vụ cho Dashboard
3. Kết quả Visualize
3.1 Grafana Dashboard
  <img width="1849" height="839" alt="image" src="https://github.com/user-attachments/assets/2b45539e-a815-48ad-8293-c0468553519d" />
3.2 Superset Dashboard
  <img width="1777" height="767" alt="image" src="https://github.com/user-attachments/assets/e69fbb03-3c88-4964-aa35-c5d42621c651" />
