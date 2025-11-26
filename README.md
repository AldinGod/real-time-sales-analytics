Real-Time Sales Analytics (Spark + Kafka)
This project demonstrates a real-time data processing pipeline using Apache Kafka and Apache Spark Structured Streaming.
The system streams fake sales events, enriches them with dimension data (users, products), and calculates real-time KPIs.

🚀 Features

✔️ Real-time ingestion
    A Python Kafka producer sends continuous fake sales events into a Kafka topic.
    
✔️ Structured Streaming processing (Spark)
    Reads events from Kafka in real time
    Parses JSON events
    Converts raw Kafka messages into structured columns
    
✔️ Data enrichment
Broadcast joins with static Parquet dimension tables:
    dim_users.parquet
    dim_products.parquet
    
✔️ Real-time KPIs
Spark calculates live metrics:
    Sales per minute
    Revenue by user segment (premium, standard, basic)
    Uses window functions and watermarking
    
All KPI results are streamed live to the console.

2. Spark Streaming Jobs
stream_raw_events.py
    Shows raw events from Kafka.
stream_kpis.py
    Main job — enriches events + calculates KPIs in real time.

▶️ How to Run
1. Start Kafka
brew services start zookeeper
brew services start kafka
2. Create Topic
kafka-topics --bootstrap-server localhost:9092 --create --topic sales_events
3. Start Producer
python kafka_producer/send_sales_events.py
4. Start Spark Streaming (main job)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  spark_app/stream_kpis.py
You will see real-time KPI updates in the console.


🎯 What This Project Demonstrates (Key Skills)
    Kafka → Spark Structured Streaming integration
    Real-time ingestion
    JSON parsing
    Broadcast joins (dimensions)
    Time windows (1-min, 5-min)
    Watermarking
    Parquet optimization
    Streaming KPIs
    
📌 Status
All core functionality is implemented and working:
✔️ Kafka producer
✔️ Spark streaming reader
✔️ Dimension enrichment
✔️ Real-time KPIs
✔️ Window aggregations
