## Sentiment Analysis Pipeline with Hadoop & HBase

end-to-end sentiment analysis pipeline that ingests social text (e.g., tweets), stores raw data in HDFS, processes data with a Hadoop MapReduce job (lexicon-based), and stores aggregated/per-record sentiment results in HBase for fast reads. This project is designed to be reproducible on a single-node or small multi-node cluster.
1. Overview & Architecture
Simple architecture (single-node test):
[Data source: tweets.json / input file] -> Flume (or cp) -> HDFS (/data/raw) -> Hadoop MapReduce Job (sentiment) -> HBase (table: sentiment_results)
•	Raw JSON lines are stored in HDFS.
•	MapReduce job reads HDFS files, tokenizes text, performs lexicon-based sentiment scoring using positive/negative word lists.
•	Reducer aggregates results per tweet/user (or writes per record) and writes final result into HBase.
This is intentionally simple so it works reliably in many teaching / small-cluster setups.
________________________________________
2. Prerequisites
•	Java 8+ (JDK)
•	Apache Hadoop (2.7+ or 3.x)
•	Apache HBase (1.2+ or 2.x matching Hadoop)
•	Apache Flume (optional — for streaming ingestion) or ability to copy files to HDFS
•	Maven (for building Java JAR)
•	Basic Linux shell familiarity
Local test: single-node pseudo-distributed Hadoop + HBase is enough.
________________________________________
3. Project structure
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
________________________________________
4. Setup — quick commands
1.	Start Hadoop (pseudo):
# start HDFS and YARN (depends on your distribution)
$ start-dfs.sh
$ start-yarn.sh
2.	Start HBase:
$ start-hbase.sh
# or /path/to/hbase/bin/start-hbase.sh
3.	Verify HDFS and HBase web UIs (namenode / hbase master) and that hbase shell works.
4.	Create HBase table (example below).
________________________________________
5. Data ingestion (simple file copy or Flume)
Option A — simplest (for development)
Copy sample file to HDFS:
hdfs dfs -mkdir -p /data/raw
hdfs dfs -put data/sample_tweets.json /data/raw/
Option B — Flume (pulling from HTTP or file)
A minimal Flume config to tail a local file and write to HDFS:
# conf/flume-twitter.conf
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
Run Flume with that config to stream appended lines to HDFS.
________________________________________
6. Preprocessing approach
•	Input is assumed to be one JSON object per line, with a field text containing the tweet/text.
•	Steps in Mapper:
o	Parse JSON line (use a simple parser like org.json or Jackson)
o	Extract text and id (or generate a UUID if none)
o	Lowercase, strip punctuation, tokenize on whitespace
o	Use lookups to count positive and negative words
o	Compute sentiment score: score = posCount - negCount
o	Label = positive if score>0, negative if score<0, neutral if score==0
•	Reducer will write results into HBase. We choose to write one row per tweet with columns: meta:id, meta:user, analysis:sentiment, analysis:score, raw:text (truncated optionally)
________________________________________
7. Troubleshooting & tips
•	If HBase writes fail: check HBase/Hadoop classpath compatibility. Use the correct HBase client version matching the server. On cluster, prefer provided scope and include minimal dependencies in the shaded jar.
•	Use DistributedCache (or Hadoop --files) to ship lexicon files rather than bundling them in the JAR if you want runtime updates:
o	job.addCacheFile(new URI("hdfs:///path/positive.txt")); and read from context.getCacheFiles() in setup.
•	If input JSON is variable, add robust parsing and logging for malformed lines.
•	For large-scale or ML-based sentiment, switch to Spark with a trained model (MLlib) or use a pre-trained transformer service, then write outputs to HBase.
________________________________________
8. Extensions & next steps
•	Replace lexicon approach with a supervised model (train offline, serve with Spark job or a streaming model).
•	Add real-time ingestion with Kafka -> Spark Streaming -> HBase.
•	Index results for searching with Elasticsearch alongside HBase.
