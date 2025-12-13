# 🚀 Real-Time Crypto Analytics Using Spark Streaming & Data Lake

## 📌 Overview
This project demonstrates an end-to-end **real-time data engineering pipeline** that ingests cryptocurrency trade data, processes it using **Apache Spark Structured Streaming**, stores it using a **Data Lake architecture (RAW & GOLD layers)**, and visualizes analytics using **Power BI**.

The pipeline transforms high-frequency trade events into **business-ready, minute-level analytics**, following industry-standard data engineering practices.

---

## 🏗️ Architecture

Real-Time Source (Crypto Trades)  
↓  
Python Producer  
↓  
Spark Structured Streaming  
↓  
RAW Parquet (Data Lake)  
↓  
GOLD Aggregations (1-minute windows)  
↓  
Power BI Dashboard  

---

## 🛠️ Tech Stack
- Python  
- Apache Spark (Structured Streaming)  
- Parquet Data Lake  
- WSL2 (Ubuntu)  
- Power BI  

---

## 🗂️ Data Layers

### RAW Layer
- Stores individual cryptocurrency trade events in **Parquet format**
- Acts as an **immutable source of truth**
- Optimized for durability and replayability

### GOLD Layer
- Stores **1-minute window aggregations**
- Optimized for analytics and BI consumption

**Metrics included:**
- `trade_count`
- `avg_price`
- `min_price`
- `max_price`
- `total_quantity`

---

## 📊 Power BI Dashboard
The Power BI dashboard provides the following insights:
- Average price trend over time
- Trade volume per minute
- Trade volume distribution
- Price volatility (min–max range)

> **Note:** Some distribution visuals use representative demo data for visualization purposes.

---

## ▶️ How to Run
1. Start the crypto trade data producer  
2. Run the Spark RAW streaming job  
3. Run the Spark GOLD aggregation job  
4. Export GOLD layer data to CSV  
5. Load the CSV file into Power BI  

---

## 🎯 Key Learnings & Outcomes
- Built a real-time, event-driven data pipeline using Spark Structured Streaming
- Implemented a medallion-style Data Lake architecture (RAW → GOLD)
- Applied time-based window aggregations with watermarks
- Optimized high-frequency data for fast BI analytics
- Gained hands-on experience with streaming, checkpointing, and fault tolerance

---

## 👤 Author
**Sahan Rashmika**  
BSc (Hons) Data Science Undergraduate  
Aspiring Data Engineer


