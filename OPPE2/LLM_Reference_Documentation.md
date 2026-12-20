## **IBD OPPE 1/2 LLM Reference Documentation**

### **Student Details**

**Student Name:** Abhijeet Kumar

**Roll Number:** 23f2004912

### **LLM Usage Details**

**1. LLM Tool Used:** ChatGPT

**Prompt Used:** "Help me build an end-to-end air quality streaming pipeline on GCP: Kafka on a separate Compute Engine VM, a PySpark batch producer on Dataproc that reads from GCS, cleans the data, fills missing hours and publishes to Kafka, and a Spark Structured Streaming consumer with 8-hour sliding windows that ranks 50 cities."

**Purpose of Usage:** Code generation and understanding (Kafka setup, producer and consumer code, Dataproc job submission).

**Reference:** OpenAI. (2026). *ChatGPT* [Large language model]. https://chatgpt.com/share/6b27c015-69e4-83e8-b078-4630eef79e43

**2. LLM Tool Used:** Google AI Mode

**Prompt Used:** "How to install Apache Kafka in KRaft mode on a Debian VM and run it as a systemd service?"

**Purpose of Usage:** Understanding Kafka installation and configuration.

**Reference:** Google. (2026). *Google AI Mode* [Large language model]. https://share.google/aimode/7WiT4PQDFhSv1ZgIQ

**3. LLM Tool Used:** Google AI Mode

**Prompt Used:** "Which Spark Kafka connector JARs are needed to read from and write to Kafka from PySpark on Dataproc?"

**Purpose of Usage:** Understanding Spark-Kafka integration dependencies.

**Reference:** Google. (2026). *Google AI Mode* [Large language model]. https://share.google/aimode/AebQlOjv1CZ11wchv

**4. LLM Tool Used:** Google AI Mode

**Prompt Used:** "How do sliding windows and watermarks work in Spark Structured Streaming?"

**Purpose of Usage:** Conceptual understanding of event-time windowing.

**Reference:** Google. (2026). *Google AI Mode* [Large language model]. https://share.google/aimode/WmQ8CYKVwXUb0iGg8

**5. LLM Tool Used:** Claude

**Prompt Used:** "Producer job is RUNNING but Kafka topic offsets are 0; consumer fails with an HDFSBackedStateStoreProvider error and shows 'Batch 0: no data'. Fix the pipeline and make the consumer print each 8-hour window once with all 50 cities ranked."

**Purpose of Usage:** Debugging and code refinement (Kafka advertised listener, streaming checkpoint location on HDFS, JSON field mismatch between producer and consumer, append mode with watermark, producer stage-wise logging) and README documentation.

**Reference:** Anthropic. (2026). *Claude* [Large language model]. https://claude.ai/share/776330e4-f261-45e5-9fca-1ebd5cee1700
