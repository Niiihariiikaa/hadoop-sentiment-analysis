# Sentiment Analysis Pipeline with Hadoop & HBase

An end-to-end sentiment analysis pipeline that ingests social text (e.g., tweets), stores raw data in **HDFS**, processes data using a **Hadoop MapReduce** job (lexicon-based sentiment scoring), and stores per-record or aggregated results in **HBase** for fast reads.

This project is reproducible on a single-node (pseudo-distributed) or small multi-node Hadoop cluster.

---

## 1. Overview & Architecture

### Architecture (Single-Node Setup)

```
[Data Source: tweets.json / input file]
                ↓
        Flume (optional) / HDFS put
                ↓
        HDFS (/data/raw)
                ↓
    Hadoop MapReduce Job (Sentiment Analysis)
                ↓
     HBase (Table: sentiment_results)
```

### Workflow

- Raw JSON lines are stored in **HDFS**
- MapReduce job:
  - Reads input from HDFS
  - Tokenizes text
  - Performs lexicon-based sentiment scoring
- Reducer writes results into **HBase**

---

## 2. Prerequisites

- Java 8+
- Apache Hadoop (2.7+ or 3.x)
- Apache HBase (version compatible with Hadoop)
- Apache Flume (optional)
- Maven
- Linux shell familiarity

> A single-node pseudo-distributed Hadoop + HBase setup is sufficient for testing.

---

## 3. Project Structure

```
sentiment-pipeline/
├── data/
│   ├── sample_tweets.json
│   ├── positive-words.txt
│   └── negative-words.txt
├── src/
│   └── main/java/com/example/sentiment/
│       ├── SentimentMapper.java
│       ├── SentimentReducer.java
│       └── SentimentDriver.java
├── pom.xml
└── README.md
```

---

## 4. Setup Instructions

### Start Hadoop

```bash
start-dfs.sh
start-yarn.sh
```

### Start HBase

```bash
start-hbase.sh
```

### Verify Services

- Check NameNode and ResourceManager UI
- Ensure `hbase shell` works

### Create HBase Table

```bash
hbase shell
```

```ruby
create 'sentiment_results',
       {NAME => 'meta'},
       {NAME => 'analysis'},
       {NAME => 'raw'}
```

---

## 5. Data Ingestion

### Option A — Simple File Copy

```bash
hdfs dfs -mkdir -p /data/raw
hdfs dfs -put data/sample_tweets.json /data/raw/
```

### Option B — Apache Flume (Streaming)

Example Flume config (`conf/flume-twitter.conf`):

```
agent.sources = src1
agent.sinks = sink1
agent.channels = ch1

agent.sources.src1.type = exec
agent.sources.src1.command = tail -F /path/to/sample_tweets.json

agent.channels.ch1.type = memory

agent.sinks.sink1.type = hdfs
agent.sinks.sink1.hdfs.path = hdfs://namenode:8020/data/raw/%Y-%m-%d/
agent.sinks.sink1.hdfs.fileType = DataStream

agent.sources.src1.channels = ch1
agent.sinks.sink1.channel = ch1
```

Run Flume:

```bash
flume-ng agent \
  --conf conf \
  --conf-file conf/flume-twitter.conf \
  --name agent \
  -Dflume.root.logger=INFO,console
```

---

## 6. Processing Logic

### Input Format

One JSON object per line:

```json
{"id": "1", "user": "alice", "text": "I love Hadoop and big data!"}
```

### Mapper Steps

1. Parse JSON
2. Extract `id`, `user`, `text`
3. Convert to lowercase
4. Remove punctuation
5. Tokenize text
6. Count positive and negative words
7. Compute score:

```
score = positive_count - negative_count
```

8. Assign sentiment:
   - positive (score > 0)
   - negative (score < 0)
   - neutral (score == 0)

---

## 7. HBase Schema

Each tweet is stored as one row:

| Column Family | Column     | Description              |
|--------------|------------|--------------------------|
| meta         | id         | Tweet ID                 |
| meta         | user       | Username                 |
| analysis     | sentiment  | positive/negative/neutral|
| analysis     | score      | Sentiment score          |
| raw          | text       | Original tweet text      |

---

## 8. Build & Run

### Build JAR

```bash
mvn clean package
```

### Run Job

```bash
hadoop jar target/sentiment-pipeline.jar \
  com.example.sentiment.SentimentDriver \
  /data/raw \
  /data/output
```

---

## 9. Troubleshooting

- Ensure Hadoop and HBase versions are compatible
- Match HBase client with server version
- Use DistributedCache or `--files` to distribute lexicon files if needed
- Add logging for malformed JSON lines

---

## 10. Future Improvements

- Replace lexicon approach with ML model (Spark MLlib or Transformer)
- Add Kafka + Spark Streaming for real-time processing
- Integrate Elasticsearch for indexing
- Build visualization dashboard (Power BI / Superset)

---

## License

This project is for educational and demonstration purposes.
