
# 📈 Stock Market Data Processing Engine Using Apache Kafka & AWS

---

## 🔗 Project Overview

The **Stock Market Data Processing Engine** is an end-to-end data engineering project designed to simulate real-time stock market data streaming, processing, storage, and analysis using **Python, Apache Kafka, and Amazon Web Services (AWS)**.

The project demonstrates how continuously generated stock market data can be streamed through Apache Kafka, consumed using Python, and stored in Amazon S3 for further analysis.

AWS Glue Crawler is used to automatically discover the data schema and create metadata tables in the AWS Glue Data Catalog. Finally, Amazon Athena is used to execute SQL queries on the stored data.

This project demonstrates a complete **real-time data engineering pipeline**, from data generation and streaming to cloud storage and analytical querying.

---

## 🎯 Business Problem

Financial institutions and stock market applications generate large volumes of data continuously. Processing and analyzing this data efficiently is important for understanding market trends and supporting financial decision-making.

The main challenges addressed by this project are:

- Handling continuously generated stock market data.
- Transferring data efficiently between different systems.
- Processing incoming financial records in near real time.
- Storing large volumes of structured data in scalable cloud storage.
- Automatically identifying data schemas for analytical processing.
- Enabling SQL-based analysis of stored stock market data.

The objective is to build a scalable data pipeline that demonstrates how real-time streaming technologies and cloud services can work together.

---

## 📊 Dataset Overview

The project uses a historical stock market dataset in CSV format to simulate real-time stock market data streaming.

The dataset contains financial information such as:

- **Index** – Stock market index or instrument identifier.
- **Date** – Date of the stock market record.
- **Open** – Opening price.
- **High** – Highest price during the trading period.
- **Low** – Lowest price during the trading period.
- **Close** – Closing price.
- **Volume** – Total trading volume.

Historical records are randomly sampled using Python and Pandas and published one by one to Kafka to simulate continuous real-time data generation.

**Note:** The project uses historical data to simulate streaming rather than a live stock market API.

---

## 🛠 Tools & Technologies

The following tools and platforms were used in this project:

- **Python** – Data processing and stock market data generation.
- **Pandas** – Reading, manipulating, and sampling CSV records.
- **Apache Kafka** – Distributed event streaming platform.
- **Kafka Producer** – Publishes stock market records to Kafka topics.
- **Kafka Consumer** – Consumes incoming stock market messages.
- **AWS EC2** – Hosting and running the Apache Kafka server.
- **Amazon S3** – Cloud object storage for consumed JSON records.
- **AWS Glue Crawler** – Automatically discovers the schema of stored data.
- **AWS Glue Data Catalog** – Maintains metadata and table definitions.
- **Amazon Athena** – SQL-based querying and data analysis.
- **Jupyter Notebook** – Development and execution of Python producer and consumer scripts.
- **SQL** – Querying and analyzing stock market data.

---

## 🏗️ Project Architecture
![Architecture](Architecture.jpg)

The project follows an end-to-end data streaming architecture:

1. **Stock Market CSV Dataset** – Historical stock market records act as the source of data.
2. **Python & Pandas** – Reads the dataset, randomly samples records, and converts them into JSON format.
3. **Kafka Producer** – Publishes stock market records to a Kafka topic.
4. **Apache Kafka on AWS EC2** – Receives and manages streaming messages through Kafka brokers and topics.
5. **Kafka Consumer** – Continuously consumes messages from the Kafka topic.
6. **Amazon S3** – Stores consumed stock market records as individual JSON files.
7. **AWS Glue Crawler** – Scans the S3 data and automatically identifies its schema.
8. **AWS Glue Data Catalog** – Creates metadata tables for the stored stock market data.
9. **Amazon Athena** – Executes SQL queries directly on the data stored in Amazon S3.

### 🔄 Data Flow

```text
Historical Stock Market CSV Dataset
                 |
                 ▼
          Python + Pandas
                 |
                 ▼
           Kafka Producer
                 |
                 ▼
        Apache Kafka on EC2
                 |
                 ▼
           Kafka Consumer
                 |
                 ▼
             Amazon S3
                 |
                 ▼
          AWS Glue Crawler
                 |
                 ▼
         AWS Glue Data Catalog
                 |
                 ▼
           Amazon Athena
                 |
                 ▼
          SQL Data Analysis
```

---

## 🔄 Project Implementation Approach

### 1. Data Collection & Processing

- Imported historical stock market data from a CSV dataset using Pandas.
- Explored the dataset and selected individual records using random sampling.
- Converted the selected records into Python dictionaries and JSON format.
- Prepared the data for continuous streaming.

### 2. Kafka Setup on AWS EC2

- Launched an AWS EC2 instance to host the Kafka server.
- Installed Java as a prerequisite for running Apache Kafka.
- Downloaded and configured Apache Kafka on the EC2 instance.
- Started the ZooKeeper service and Kafka broker using the project's ZooKeeper-based setup.
- Configured Kafka listeners to allow communication between the local Python environment and the EC2 instance.
- Created a Kafka topic for stock market data.

### 3. Kafka Producer Implementation

- Installed the `kafka-python` library in Python.
- Established a connection between the Python application and the Kafka broker.
- Configured JSON serialization to convert Python records into bytes.
- Implemented a Kafka Producer to publish stock market records to the Kafka topic.
- Used a continuous loop and time delay to simulate real-time data streaming.

### 4. Kafka Consumer Implementation

- Implemented a Kafka Consumer using Python.
- Subscribed to the stock market Kafka topic.
- Configured JSON deserialization to convert incoming messages into Python dictionaries.
- Continuously consumed the incoming stock market records.
- Prepared consumed messages for cloud storage.

### 5. Data Storage in Amazon S3

- Created an Amazon S3 bucket to store stock market records.
- Integrated Python with Amazon S3 using the `s3fs` library.
- Configured AWS credentials and access to the S3 bucket.
- Uploaded consumed stock market records as individual JSON files.
- Used unique filenames to avoid overwriting previously stored records.

### 6. AWS Glue Crawler & Data Catalog

- Configured an AWS Glue Crawler to scan the stock market data stored in Amazon S3.
- Automatically discovered the schema and data structure of the JSON files.
- Created a database and metadata tables in the AWS Glue Data Catalog.
- Made the stored data available for SQL-based querying.

### 7. Data Analysis Using Amazon Athena

- Connected Amazon Athena to the AWS Glue Data Catalog.
- Queried the stock market records stored in Amazon S3 using SQL.
- Performed analytical operations such as counting records, finding maximum closing prices, and calculating average stock prices.
- Verified that the number of stored records increased as new streaming messages arrived.

---

## 📈 Key Operations & SQL Analysis

The following SQL operations can be performed using Amazon Athena:

**1. Retrieve Stock Market Records**

```sql
SELECT *
FROM stock_market_table
LIMIT 10;
```

**2. Count Total Records**

```sql
SELECT COUNT(*)
FROM stock_market_table;
```

**3. Find Maximum Closing Price**

```sql
SELECT MAX(close)
FROM stock_market_table;
```

**4. Calculate Average Closing Price**

```sql
SELECT AVG(close)
FROM stock_market_table;
```

**5. Find Minimum Closing Price**

```sql
SELECT MIN(close)
FROM stock_market_table;
```

*Note: The table and column names depend on the schema generated by AWS Glue Crawler.*

---

## 📊 Project Outcomes

- Successfully implemented a stock market data streaming pipeline using Apache Kafka and Python.
- Deployed Apache Kafka on an AWS EC2 instance.
- Implemented Kafka Producer and Consumer for continuous data transfer.
- Simulated real-time stock market data using historical CSV records.
- Integrated Kafka Consumer with Amazon S3 for cloud-based data storage.
- Automated schema discovery using AWS Glue Crawler.
- Created metadata tables using AWS Glue Data Catalog.
- Successfully queried stored stock market data using Amazon Athena.
- Demonstrated end-to-end integration of streaming technologies and AWS cloud services.

---

## 🚀 Applications & Real-World Use Cases

The architecture and concepts demonstrated in this project can be applied to:

- **Stock Market Monitoring** – Processing continuous stock price updates.
- **Financial Data Pipelines** – Collecting and transferring financial transaction records.
- **Real-Time Analytics** – Analyzing continuously generated business data.
- **Trading Applications** – Building data pipelines for market monitoring systems.
- **Cloud Data Warehousing** – Storing and querying large volumes of financial records.
- **Event-Driven Applications** – Transferring events between distributed applications.

---

## 📚 Key Learnings

Through this project, I gained practical experience in:

- Understanding Apache Kafka architecture and event streaming.
- Working with Kafka Producers, Consumers, Brokers, Topics, and Partitions.
- Building Python-based data streaming applications.
- Processing structured data using Pandas.
- Deploying Kafka on AWS EC2.
- Integrating Python applications with Amazon S3.
- Understanding AWS Glue Crawlers and Data Catalog.
- Performing SQL-based analysis using Amazon Athena.
- Building an end-to-end cloud-based data engineering pipeline.

---

## 📂 Dataset Source

- **Dataset:** Historical Stock Market Dataset
- **Format:** CSV
- **Source:** Stock market historical data used for streaming simulation.

---

## 🧾 Final Conclusion

This project demonstrates an end-to-end **stock market data engineering pipeline** using **Python, Apache Kafka, and AWS services**.

By integrating Kafka Producers and Consumers with Amazon S3, AWS Glue, and Amazon Athena, the project showcases how continuously generated financial data can be transferred, stored, organized, and queried efficiently.

The implementation provides practical exposure to distributed event streaming, cloud storage, automated schema discovery, and SQL-based data analysis.

Overall, this project helped build a strong understanding of **real-time data streaming, cloud-based data pipelines, and modern data engineering technologies**.
