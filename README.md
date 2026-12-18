# AWS Certified Machine Learning Engineer – Associate (MLA-C02)
## Comprehensive Study Notes

*Prepared as original study notes organized around the structure of Stephane Maarek / Sundog Education's AWS Certified Machine Learning Engineer – Associate (MLA-C02) course on Udemy, cross-checked against AWS's official MLA-C02 exam guide and public AWS documentation.*

---

## Table of Contents

- [How to Use This Guide](#how-to-use-this-guide)
- [Exam Overview: MLA-C02 Domains](#exam-overview-mla-c02-domains)
- [Part 1 — Data Ingestion and Storage](#part-1-data-ingestion-and-storage)
  - [1.1 Types and Properties of Data](#11-types-and-properties-of-data)
  - [1.2 Data Warehouses, Data Lakes, and Lakehouses](#12-data-warehouses-data-lakes-and-lakehouses)
  - [1.3 ETL Pipelines](#13-etl-pipelines)
  - [1.4 Amazon S3](#14-amazon-s3)
  - [1.5 EC2 Instance Storage: EBS, EFS, and FSx](#15-ec2-instance-storage-ebs-efs-and-fsx)
  - [1.6 Streaming Ingestion: Kinesis, Firehose, and MSK](#16-streaming-ingestion-kinesis-firehose-and-msk)
  - [Key Takeaways — Data Ingestion and Storage](#key-takeaways-data-ingestion-and-storage)
- [Part 2 — Data Transformation, Integrity, and Feature Engineering](#part-2-data-transformation-integrity-and-feature-engineering)
  - [2.1 Amazon EMR and the Hadoop/Spark Ecosystem](#21-amazon-emr-and-the-hadoopspark-ecosystem)
  - [2.2 Feature Engineering Fundamentals](#22-feature-engineering-fundamentals)
  - [2.3 Labeling and Annotating Training Data](#23-labeling-and-annotating-training-data)
  - [2.4 SageMaker Data Wrangler](#24-sagemaker-data-wrangler)
  - [2.5 Bias Detection and Explainability Concepts](#25-bias-detection-and-explainability-concepts)
  - [2.6 AWS Glue in Depth](#26-aws-glue-in-depth)
  - [2.7 Amazon Athena](#27-amazon-athena)
  - [Key Takeaways — Data Transformation and Feature Engineering](#key-takeaways-data-transformation-and-feature-engineering)
- [Part 3 — AWS Managed AI Services](#part-3-aws-managed-ai-services)
  - [Key Takeaways — AWS Managed AI Services](#key-takeaways-aws-managed-ai-services)
- [Part 4 — SageMaker Built-In Algorithms](#part-4-sagemaker-built-in-algorithms)
  - [Key Takeaways — Built-In Algorithms](#key-takeaways-built-in-algorithms)
- [Part 5 — Model Training, Tuning, and Evaluation](#part-5-model-training-tuning-and-evaluation)
  - [5.1 Deep Learning Fundamentals](#51-deep-learning-fundamentals)
  - [5.2 Evaluating Model Performance](#52-evaluating-model-performance)
  - [5.3 Automatic Model Tuning (Hyperparameter Optimization)](#53-automatic-model-tuning-hyperparameter-optimization)
  - [5.4 Debugging and Tracking Training](#54-debugging-and-tracking-training)
  - [Key Takeaways — Model Training, Tuning, and Evaluation](#key-takeaways-model-training-tuning-and-evaluation)
- [Part 6 — Generative AI Model Fundamentals](#part-6-generative-ai-model-fundamentals)
  - [6.1 The Transformer Architecture](#61-the-transformer-architecture)
  - [6.2 From Transformers to LLMs](#62-from-transformers-to-llms)
  - [6.3 Foundation Models and AWS's Options](#63-foundation-models-and-awss-options)
  - [6.4 Adapting Foundation Models](#64-adapting-foundation-models)
  - [6.5 Prompting Techniques](#65-prompting-techniques)
  - [Key Takeaways — Generative AI Model Fundamentals](#key-takeaways-generative-ai-model-fundamentals)
- [Part 7 — Building Generative AI Applications with Amazon Bedrock](#part-7-building-generative-ai-applications-with-amazon-bedrock)
  - [7.1 Amazon Bedrock Overview](#71-amazon-bedrock-overview)
  - [7.2 Customizing Models in Bedrock](#72-customizing-models-in-bedrock)
  - [7.3 Retrieval-Augmented Generation (RAG)](#73-retrieval-augmented-generation-rag)
  - [7.4 LLM Agents](#74-llm-agents)
  - [7.5 The Model Context Protocol (MCP)](#75-the-model-context-protocol-mcp)
  - [7.6 Evaluating and Optimizing Generative AI Applications](#76-evaluating-and-optimizing-generative-ai-applications)
  - [Key Takeaways — Building GenAI Applications with Bedrock](#key-takeaways-building-genai-applications-with-bedrock)
- [Part 8 — Machine Learning Operations (MLOps)](#part-8-machine-learning-operations-mlops)
  - [8.1 Deploying Models for Inference](#81-deploying-models-for-inference)
  - [8.2 Containers for ML](#82-containers-for-ml)
  - [8.3 Infrastructure as Code](#83-infrastructure-as-code)
  - [8.4 CI/CD for ML and AI](#84-cicd-for-ml-and-ai)
  - [8.5 Workflow Orchestration](#85-workflow-orchestration)
  - [8.6 Data Lakes and Governance with Lake Formation](#86-data-lakes-and-governance-with-lake-formation)
  - [8.7 Model Monitoring and Drift Detection](#87-model-monitoring-and-drift-detection)
  - [Key Takeaways — MLOps](#key-takeaways-mlops)
- [Part 9 — Security, Identity, and Compliance](#part-9-security-identity-and-compliance)
  - [9.1 IAM Fundamentals](#91-iam-fundamentals)
  - [9.2 Protecting SageMaker Workloads](#92-protecting-sagemaker-workloads)
  - [9.3 KMS and Encryption Concepts](#93-kms-and-encryption-concepts)
  - [9.4 Other Key Security Services](#94-other-key-security-services)
  - [9.5 Networking Fundamentals for ML Workloads](#95-networking-fundamentals-for-ml-workloads)
  - [Key Takeaways — Security, Identity, and Compliance](#key-takeaways-security-identity-and-compliance)
- [Part 10 — Management and Governance](#part-10-management-and-governance)
  - [10.1 Amazon CloudWatch](#101-amazon-cloudwatch)
  - [10.2 AWS CloudTrail](#102-aws-cloudtrail)
  - [10.3 AWS Config](#103-aws-config)
  - [10.4 AWS X-Ray](#104-aws-x-ray)
  - [10.5 Amazon QuickSight](#105-amazon-quicksight)
  - [10.6 Cost Management](#106-cost-management)
  - [Key Takeaways — Management and Governance](#key-takeaways-management-and-governance)
- [Part 11 — ML and AI System Architecture Best Practices](#part-11-ml-and-ai-system-architecture-best-practices)
  - [11.1 Responsible AI: Core Dimensions](#111-responsible-ai-core-dimensions)
  - [11.2 The AWS Well-Architected Machine Learning Lens](#112-the-aws-well-architected-machine-learning-lens)
  - [11.3 Human-in-the-Loop Patterns](#113-human-in-the-loop-patterns)
  - [Key Takeaways — ML Best Practices](#key-takeaways-ml-best-practices)
- [Part 12 — Exam Preparation](#part-12-exam-preparation)
  - [Format at a Glance](#format-at-a-glance)
  - [Strategy](#strategy)
  - [What to Review the Night Before (Quick-Hit List)](#what-to-review-the-night-before-quick-hit-list)
  - [Exam-Day Logistics](#exam-day-logistics)
  - [Further Official Resources](#further-official-resources)
- [Glossary of Key Terms](#glossary-of-key-terms)
- [Closing Notes](#closing-notes)

---

## How to Use This Guide

This guide is organized into the same twelve content areas the course covers, each ending with a **Key Takeaways** box you can use for rapid review. Comparison tables are provided wherever the exam is likely to test you on choosing between similar services. A glossary and exam-day strategy section close out the guide.

## Exam Overview: MLA-C02 Domains

The AWS Certified Machine Learning Engineer – Associate (MLA-C02) exam validates the ability to implement ML workloads in production and operationalize them using AWS services, with particular emphasis on Amazon SageMaker AI and, in this updated version, Amazon Bedrock and generative AI. The exam runs 130 minutes, has 65 scored questions (plus unscored trial questions), and costs $150 USD.

| Domain | Weight |
|---|---|
| 1. Data Preparation for ML and AI | 28% |
| 2. ML Model and Foundation Model (FM) Development | 24% |
| 3. Deployment and Orchestration of ML and AI Workflows | 24% |
| 4. Operating, Monitoring, and Securing ML and AI Solutions | 24% |

---

# Part 1 — Data Ingestion and Storage

## 1.1 Types and Properties of Data

Data you'll work with in ML pipelines falls into three structural categories:

- **Structured data** lives in a fixed schema — rows and columns, like a relational database table, a clean CSV, or a spreadsheet. It's easy to query and index.
- **Semi-structured data** has some organizational markers (tags, key/value pairs, nested hierarchies) but no rigid schema — JSON, XML, and log files with varying fields are typical examples.
- **Unstructured data** has no inherent schema at all — free text, images, audio, and video. It generally needs preprocessing (feature extraction, embeddings) before a model can use it.

Beyond structure, data is also commonly described by three properties, sometimes called the "three V's":

- **Volume** — how much data you have, from gigabytes to petabytes. Volume drives decisions about storage class and distributed processing.
- **Velocity** — how fast data arrives. High-velocity data (sensor streams, clickstreams) usually needs a streaming ingestion path rather than batch loads.
- **Variety** — how many different formats and sources you're combining. High variety pushes you toward data lakes rather than rigid warehouses.

## 1.2 Data Warehouses, Data Lakes, and Lakehouses

![Data lake vs. data warehouse vs. lakehouse](images/01_data_lake_vs_warehouse.png)

*Figure 1.1 — How raw data flows from source systems into a lake, a warehouse, or both.*


| | Data Warehouse | Data Lake | Lakehouse |
|---|---|---|---|
| **Schema** | Schema-on-write (ETL) | Schema-on-read (ELT) | Both |
| **Data types** | Primarily structured | Structured, semi-structured, unstructured | Both |
| **Agility** | Lower — schema defined up front | High — accepts raw data as-is | High |
| **Typical AWS service** | Amazon Redshift | Amazon S3 (+ Glue + Athena) | S3 + Lake Formation, or Redshift Spectrum |
| **Best for** | Fast, complex BI queries against known schemas | Flexible storage for data science, ML, and unknown future uses | Combining BI-grade performance with data-lake flexibility |
| **Cost** | Higher (optimized for queries) | Lower (object storage), but can rise with heavy processing | Mixed |

In practice, many architectures land data in a lake first (cheap, flexible, holds everything) and later curate a subset into a warehouse for fast, well-governed BI queries. A **data mesh** is a complementary organizational pattern — rather than a single central team owning all data, individual domain teams own "data products" they publish for other teams to consume, with federated governance and self-service tooling. It's a management philosophy, not a specific AWS service.

## 1.3 ETL Pipelines

![ETL pipeline on AWS](images/02_etl_pipeline.png)

*Figure 1.2 — The Extract, Transform, Load stages and the services typically used at each.*


**ETL (Extract, Transform, Load)** moves data from source systems into a warehouse or lake:

1. **Extract** — pull raw data from databases, APIs, flat files, or streams, in real time or batches.
2. **Transform** — clean, enrich, reformat, aggregate, encode, or otherwise reshape the data for its destination.
3. **Load** — write the transformed data to its target, in batches or as a stream.

On AWS, **AWS Glue** is the primary managed, serverless ETL service, and orchestration of multi-step pipelines is typically handled with **Amazon EventBridge**, **AWS Step Functions**, **Amazon Managed Workflows for Apache Airflow (MWAA)**, or **AWS Lambda**.

Common raw data sources include **JDBC** (Java Database Connectivity — platform-independent, language-dependent) and **ODBC** (Open Database Connectivity — platform-dependent via drivers, language-independent), plus raw logs, APIs, and streams.

### File Formats You Need to Recognize

| Format | Type | Best for |
|---|---|---|
| **CSV** | Text, row-based | Small/medium tabular interchange, human-readable |
| **JSON** | Text, key-value | Semi-structured/nested data, web and API interchange |
| **Avro** | Binary, row-based | Big-data streaming; stores schema with the data; supports schema evolution |
| **Parquet** | Binary, **columnar** | Analytics at scale — read only the columns you need, strong compression |
| **ORC** | Binary, columnar | Similar role to Parquet, common in the Hadoop/Hive ecosystem |

Columnar formats (Parquet, ORC) dramatically cut cost and improve performance for analytical engines like Athena and Redshift Spectrum because they let the engine skip columns that aren't part of the query.

## 1.4 Amazon S3

Amazon S3 is the default backbone of most AWS data lakes and ML pipelines.

- **Buckets** are created in a specific *region* (S3 only looks global); bucket names must be globally unique (or regionally unique with the newer account-regional namespace), lowercase, and cannot look like an IP address.
- **Objects** are identified by a *key*, which is the full path (there's no true concept of folders — keys just contain `/` characters that the console renders as a folder tree). Objects can be up to 5 TB (multi-part upload required above 5 GB, recommended above 100 MB).
- **Versioning**, enabled at the bucket level, protects against accidental deletes/overwrites by keeping prior versions under the same key.
- **Replication** (Cross-Region or Same-Region) requires versioning on both buckets, is asynchronous, and only replicates *new* objects going forward (existing objects need S3 Batch Replication).

### S3 Storage Classes

![S3 storage class lifecycle](images/03_s3_storage_tiers.png)

*Figure 1.3 — S3 lifecycle rules automatically move objects to colder, cheaper tiers over time.*


| Class | Availability | AZs | Min. storage duration | Use case |
|---|---|---|---|---|
| Standard | 99.99% | ≥3 | None | Frequently accessed data |
| Intelligent-Tiering | 99.9% | ≥3 | None | Unknown/changing access patterns (auto-moves between tiers, no retrieval fee) |
| Standard-IA | 99.9% | ≥3 | 30 days | Infrequent access, rapid retrieval needed |
| One Zone-IA | 99.5% | 1 | 30 days | Recreatable or secondary-copy data |
| Glacier Instant Retrieval | 99.9% | ≥3 | 90 days | Archive accessed about once a quarter, millisecond retrieval |
| Glacier Flexible Retrieval | 99.99% | ≥3 | 90 days | Archive, retrieval in minutes to hours |
| Glacier Deep Archive | 99.99% | ≥3 | 180 days | Long-term archive, 12–48 hour retrieval |

All classes share the same extremely high **durability** (11 nines, 99.999999999%). **Lifecycle rules** automate the transition between classes (e.g., move to Standard-IA after 60 days, to Glacier after 6 months) and the expiration (deletion) of old data.

### S3 Security and Encryption

Access is governed by **IAM policies** (user-based) and **bucket/object/ACL policies** (resource-based); an S3 object is accessible if IAM *or* the resource policy allows it, and nothing explicitly denies it. For encryption at rest:

| Method | Who manages keys | Notes |
|---|---|---|
| SSE-S3 | AWS | Default; AES-256 |
| SSE-KMS | AWS KMS (you control policy) | Adds CloudTrail auditing of key usage; subject to KMS API request quotas |
| DSSE-KMS | AWS KMS, double-encrypted | For compliance regimes requiring layered encryption |
| SSE-C | Customer, provided per-request over HTTPS | S3 never stores the key |
| Client-side | Customer, entirely outside AWS | Client encrypts/decrypts; S3 just stores ciphertext |

**S3 event notifications** (to SNS, SQS, or Lambda, or via EventBridge for richer filtering) let you react to object creation, deletion, or restoration — a common pattern for triggering downstream processing such as thumbnail generation or ingestion pipelines. **S3 Access Points** and **S3 Object Lambda** let you scope and transform access to shared buckets without duplicating data.

## 1.5 EC2 Instance Storage: EBS, EFS, and FSx

| | Amazon EBS | Amazon EFS | Amazon FSx |
|---|---|---|---|
| **Type** | Block storage (network drive) | Managed NFS file system | Managed 3rd-party file systems (Windows File Server, Lustre, NetApp ONTAP, OpenZFS) |
| **Attachment** | One EC2 instance at a time (per AZ) | Many instances, multi-AZ | Varies by FSx type |
| **Scope** | Locked to a single Availability Zone | Regional / multi-AZ | Varies |
| **OS support** | Any | Linux only (POSIX) | Depends on type (Windows, Linux, etc.) |
| **Typical use** | Root/data volumes for a single instance | Shared content, web serving, WordPress | HPC/ML scratch storage (Lustre), Windows file shares, enterprise NAS migration |

**FSx for Lustre** deserves special attention for ML workloads: it offers sub-millisecond latency and hundreds of GB/s of throughput, integrates natively with S3 (read S3 as a file system, write results back to S3), and comes in **Scratch** (temporary, non-replicated, high burst) or **Persistent** (replicated, durable) deployment modes — exactly the kind of high-throughput storage SageMaker training jobs use via the S3/FSx for Lustre input mode.

## 1.6 Streaming Ingestion: Kinesis, Firehose, and MSK

![Streaming ingestion options on AWS](images/04_streaming_ingestion.png)

*Figure 1.4 — Choosing between Kinesis Data Streams, Amazon Data Firehose, and Amazon MSK.*


| | Kinesis Data Streams | Amazon Data Firehose | Amazon MSK (Kafka) |
|---|---|---|---|
| **Role** | Real-time stream storage you read from with your own producer/consumer code | Fully managed delivery to a destination (no custom consumer code) | Fully managed Apache Kafka |
| **Latency** | Real-time | Near real-time (buffers by size/time) | Real-time |
| **Retention / replay** | Up to 365 days; consumers can replay | No storage — delivers and forgets | Configurable, stored on EBS |
| **Destinations** | Your own apps, Lambda, Firehose, Managed Service for Apache Flink | S3, Redshift, OpenSearch, 3rd-party (Splunk, Datadog…), custom HTTP | Your own producers/consumers |
| **Scaling** | Provisioned (shards) or On-Demand | Fully automatic | Cluster broker count/size you manage (or MSK Serverless) |
| **Max message size** | 1 MiB per record (10 MiB with some constraints) | N/A (buffers to ~1 MiB) | 1 MB default, configurable higher |

**Amazon Managed Service for Apache Flink** (formerly Kinesis Data Analytics) lets you run SQL or full Flink applications directly against a Kinesis or MSK stream — useful for continuous aggregation, anomaly detection (it ships AWS's own **Random Cut Forest** SQL function), and streaming ETL.

## Key Takeaways — Data Ingestion and Storage

- Know the **S3 storage class** table cold — availability, AZ count, minimum duration, and retrieval behavior are classic exam fodder.
- **Data Warehouse = schema-on-write / ETL; Data Lake = schema-on-read / ELT.**
- **Parquet/ORC (columnar)** beat CSV/JSON for analytical query cost and speed — a very common "which format should they use" question.
- **EBS** is single-AZ, single-instance block storage; **EFS** is multi-AZ Linux-only shared file storage; **FSx for Lustre** is the go-to for high-throughput ML training data, with native S3 integration.
- **Kinesis Data Streams** = you write the consumer, replay-capable; **Firehose** = fully managed delivery, no replay; **MSK** = managed Kafka when you need the Kafka ecosystem specifically.

---

# Part 2 — Data Transformation, Integrity, and Feature Engineering

## 2.1 Amazon EMR and the Hadoop/Spark Ecosystem

**Amazon EMR (Elastic MapReduce)** is a managed big-data platform running Hadoop, Spark, Hive, Presto, Flink, and related tools on a cluster of EC2 instances (or serverlessly with **EMR Serverless**, or on Kubernetes with **EMR on EKS**).

An EMR cluster has three node types:

- **Master node** — manages the cluster (single instance).
- **Core nodes** — host HDFS data and run tasks; can be resized, but shrinking risks data loss.
- **Task nodes** — run tasks only, hold no data, so they're the safe place to use Spot Instances for burst capacity.

EMR charges hourly on top of underlying EC2 costs, integrates with S3 (via **EMRFS**, which lets S3 be addressed like HDFS), CloudWatch, IAM, and CloudTrail, and is the natural home for **Apache Spark** — including Spark's own MLlib library (classification, regression, clustering, recommendation via ALS, and more), Spark Structured Streaming, and notebook interfaces like Zeppelin or EMR Notebooks.

## 2.2 Feature Engineering Fundamentals

Feature engineering is the art of shaping raw data into the inputs a model can learn from effectively — famously summarized by Andrew Ng as "applied machine learning is basically feature engineering." Key concerns:

- **The curse of dimensionality**: too many features relative to data points produces sparse, hard-to-learn data. Dimensionality-reduction techniques like **PCA** and **K-Means** can compress many raw features into fewer, more informative ones.
- **Tokenization** for text: splitting text into words, subwords, or model-specific tokens before further processing (normalizing case, removing noise characters, domain-specific augmentation to cover specialized vocabulary).

### Handling Missing Data

| Technique | Notes |
|---|---|
| Mean/median replacement | Fast, but only works per-column, ignores correlations, can't handle categorical data well; median is more robust to outliers than mean |
| Dropping rows | Only reasonable when few rows are affected and it won't bias the dataset |
| KNN imputation | Averages the *k* most similar rows; assumes numerical data |
| Deep learning / regression imputation | More accurate, especially for categorical data, but complex; MICE (Multiple Imputation by Chained Equations) is a common regression-based approach |
| Collect more data | Often the best fix, if feasible |

### Handling Unbalanced Data (e.g., fraud detection)

- **Oversampling** — duplicate minority-class samples.
- **Undersampling** — discard majority-class samples (risks throwing away useful data).
- **SMOTE** (Synthetic Minority Over-sampling TEchnique) — generates *new* synthetic minority samples from nearest neighbors; generally outperforms plain oversampling.
- **Adjusting the classification threshold** — raising the threshold reduces false positives at the cost of more false negatives, and vice versa.

### Handling Outliers

Standard deviation gives a principled way to flag outliers (points more than *k* standard deviations from the mean). Whether to remove them depends on context — a single power user skewing a recommendation system is a nuisance, but you shouldn't discard legitimate high-income earners just because you want a "cleaner" distribution. AWS's **Random Cut Forest** algorithm (built into SageMaker, Kinesis Data Analytics, and QuickSight) is purpose-built for anomaly/outlier detection.

### Other Common Transformations

- **Binning** — bucket continuous values into ranges (e.g., age brackets); quantile binning keeps bucket sizes even.
- **Transforming** — apply a function (e.g., log transform) to reshape a skewed distribution.
- **One-hot encoding** — represent categories as a vector of 0s with a single 1, common for deep learning.
- **Scaling / normalization** — rescale features to comparable ranges so no single feature dominates by magnitude alone; especially important for neural networks.
- **Shuffling** — randomize training data order so a model doesn't learn spurious patterns from collection order.

### Protecting Sensitive Data

- **Masking** — obscure part of a value (e.g., show only the last 4 digits of a card number); supported in **Glue DataBrew** and **Redshift**.
- **Anonymization** — replace with random values, shuffle, hash, or encrypt (deterministic or probabilistic).
- When preparing data for **fine-tuning or training an AI model**, validate format and required fields, verify prompt/completion pairs are consistent (not contradictory), remove duplicates or malformed records, and screen for unsafe or policy-violating content *before* training — this is a data-preparation responsibility distinct from runtime guardrails like Bedrock Guardrails.

## 2.3 Labeling and Annotating Training Data

Supervised learning needs labeled examples — inputs paired with a known target. A **label** answers one question about an entire item ("this image contains a dog"); an **annotation** is richer, marking specific regions, entities, or relationships (bounding boxes, named entities, segmentation masks). Common annotation tasks include image/text classification, multi-label classification, object detection, semantic segmentation, and named entity recognition.

Labels can come from three sources, roughly in order of cost: **existing business data** you already track (purchases, churn, clicks — cheapest, check this first), **human annotation** (in-house experts, vendors, or crowd workforces — most accurate for judgment calls, but slow and costly), and **model-assisted labeling** (a pre-trained model does a first pass, e.g., Rekognition for images or Comprehend for text, and humans review only the uncertain cases — "active learning"). Label quality depends heavily on clear annotation guidelines, using multiple annotators to check agreement, and spot-checking low-confidence labels.

> **Note:** SageMaker Ground Truth and Mechanical Turk historically provided managed human-labeling workflows on AWS, but are now in maintenance mode — know they exist conceptually, but the exam is testing the *skill* of labeling and annotating data, not a specific legacy console workflow.

## 2.4 SageMaker Data Wrangler

A visual interface inside SageMaker Studio for importing, visualizing, and transforming data with 300+ built-in transformations (or custom pandas/PySpark code), plus a "Quick Model" feature to sanity-check a dataset's predictive signal before committing to full training. Sources include S3, Athena, Redshift, and JDBC connections; notable capabilities include image transforms, class balancing (oversampling, undersampling, SMOTE), missing-data imputation, outlier handling, and PCA-based dimensionality reduction.

## 2.5 Bias Detection and Explainability Concepts

Common pre-training bias metrics compare outcomes across demographic "facets":

| Metric | What it measures |
|---|---|
| Class Imbalance (CI) | One facet has far fewer training examples than another |
| Difference in Proportions of Labels (DPL) | Imbalance of positive outcomes between facet values |
| KL / Jensen-Shannon Divergence | How much two facets' outcome distributions diverge |
| Total Variation Distance (TVD) | L1-norm difference between facet outcome distributions |
| Kolmogorov-Smirnov (KS) | Maximum divergence between facet outcome distributions |
| Conditional Demographic Disparity (CDD) | Disparity in outcomes between facets, overall and by subgroup |

For explaining individual predictions, **Shapley values** (from cooperative game theory) estimate each feature's contribution to a prediction by measuring the effect of including/excluding it; **SHAP** (SHapley Additive exPlanations) is the common approximation technique, and **Partial Dependence Plots (PDPs)** visualize how a prediction changes as one feature's value changes while others are held constant.

## 2.6 AWS Glue in Depth

- **Glue Crawlers** scan data (commonly in S3) and populate the **Glue Data Catalog** with inferred schema — the catalog stores only metadata; your data stays where it is. Once cataloged, tools like Athena, Redshift Spectrum, EMR, and QuickSight can query it as if it were structured.
- Partition layout matters: organize S3 keys (e.g., `yyyy/mm/dd/device` vs. `device/yyyy/mm/dd`) to match your most common query pattern, since the crawler derives partitions from the key structure.
- **AWS Glue Studio** gives you a visual, DAG-based ETL job editor.
- **AWS Glue DataBrew** is a no-code visual data-prep tool with 250+ ready-made transformations, including PII handling transforms (substitution, shuffling, deterministic/probabilistic encryption, masking, hashing).
- **AWS Glue Data Quality** lets you define (or auto-recommend) data quality rules using its own Data Quality Definition Language (DQDL), and can fail a job or just report violations to CloudWatch.

## 2.7 Amazon Athena

Athena is a **serverless**, Presto-based SQL query engine directly over data in S3 — no loading required. It supports CSV, JSON, ORC, Parquet, and Avro, and is priced per terabyte scanned ($5/TB), which is exactly why columnar formats and partitioning matter so much: they shrink the amount of data a query has to scan. **Athena is not meant for ETL or highly formatted BI reporting** — that's Glue's and QuickSight's job respectively. Modern Athena, backed by **Apache Iceberg** table format, also supports ACID transactions and time-travel queries. `CREATE TABLE AS SELECT` (CTAS) is a common trick for converting data to a more efficient format (e.g., CSV to Parquet) directly through Athena.

## Key Takeaways — Data Transformation and Feature Engineering

- EMR's three node types: **Master** (manages), **Core** (data + tasks, risky to shrink), **Task** (compute only, safe for Spot).
- Know your **imputation** options and their tradeoffs — mean/median is simple but weak; KNN/regression/deep learning are stronger but costlier.
- **SMOTE** is the standard answer for "synthetically balance a rare positive class."
- **Glue Crawler → Data Catalog → Athena/Redshift Spectrum/EMR** is the canonical "query data in S3 without moving it" pattern.
- **Labeling vs. annotation**: a label is one judgment about a whole item; an annotation marks structure (boxes, masks, entities) within it.

---

# Part 3 — AWS Managed AI Services

These are pre-trained, API-driven services that let you add AI capability without training your own models. They're billed per use (often per character, minute, or image), scale automatically, and are the right answer whenever a question asks for the *fastest* or *lowest-maintenance* way to add a common AI capability.

| Service | Purpose | Notable features |
|---|---|---|
| **Amazon Comprehend** | Natural language processing | Sentiment analysis, entity recognition, key phrase extraction, language detection, PII detection, custom classification and custom entity recognition |
| **Amazon Translate** | Machine translation | Real-time and batch translation, custom terminology |
| **Amazon Transcribe** | Speech to text | Automatic speech recognition, PII redaction, toxicity detection, custom vocabularies and custom language models for domain jargon |
| **Amazon Polly** | Text to speech | Lexicons for pronunciation, SSML markup for control, multiple voice engines, speech marks for lip-sync/timing |
| **Amazon Rekognition** | Image and video analysis | Object/scene detection, custom labels (train on your own images), content moderation with custom moderation adaptors |
| **Amazon Lex** | Conversational chatbots | Slots (structured parameters) and intents, same tech underlying Alexa |
| **Amazon Personalize** | Recommendation engine | Recipes for different use cases — USER_PERSONALIZATION, PERSONALIZED_RANKING, POPULAR_ITEMS, RELATED_ITEMS, USER_SEGMENTATION |
| **Amazon Textract** | Document text/data extraction | Pulls text, forms, and tables out of scanned documents, beyond plain OCR |
| **Amazon Quick** (formerly Amazon Q Business) | Generative-AI-powered enterprise assistant | Index/RAG over enterprise content, automation flows, actions/MCP integrations |

AWS also offers purpose-built AI silicon relevant to this domain: **AWS Trainium** (training) and **AWS Inferentia** (inference) chips, available through EC2 instance families (e.g., Trn1, Inf1, Inf2), which can significantly cut the cost of large-scale deep learning compared to general-purpose GPU instances.

## Key Takeaways — AWS Managed AI Services

- These services trade flexibility for zero ML expertise required — recognize each by its one-line purpose (Comprehend = NLP, Rekognition = vision, Transcribe = speech-to-text, Polly = text-to-speech, Textract = document extraction, Personalize = recommendations, Lex = chatbots).
- "I need this fast, with no model training, no infrastructure" almost always points to one of these — not SageMaker.

---

# Part 4 — SageMaker Built-In Algorithms

SageMaker ships a library of pre-built, optimized algorithms you can train on your own data without writing model code. The exam tests recognition — given a problem description, pick the matching algorithm.

| Algorithm | Problem type | Typical input | Notes |
|---|---|---|---|
| **Linear Learner** | Classification/regression | Tabular (RecordIO-protobuf or CSV) | Combines multiple models internally, picks the best |
| **XGBoost** | Classification/regression | Tabular (CSV, libsvm, Parquet) | Gradient-boosted trees; extremely popular, strong on tabular data |
| **LightGBM** | Classification/regression | Tabular | Gradient boosting optimized for speed/memory on large datasets |
| **Seq2Seq** | Sequence to sequence (translation, summarization) | Tokenized text (RecordIO-protobuf) | Encoder-decoder with attention |
| **DeepAR** | Time-series forecasting | Multiple related time series (JSON lines) | Learns across many related series at once, outperforms single-series models when you have many similar series |
| **BlazingText** | Text classification, word embeddings | Text | Highly optimized Word2Vec and text classification |
| **Object2Vec** | General-purpose embeddings | Paired data | Learns embeddings for pairs of objects (e.g., sentence-sentence, product-product) |
| **Object Detection** | Locate + classify objects in images | Images (RecordIO or image files + annotations) | Outputs bounding boxes and class labels |
| **Image Classification** | Whole-image labeling | Images | Based on CNN architectures (e.g., ResNet) |
| **Semantic Segmentation** | Pixel-level classification | Images | Outputs a per-pixel label mask |
| **Random Cut Forest (RCF)** | Anomaly detection | Tabular | Unsupervised; also embedded in Kinesis Data Analytics and QuickSight |
| **Neural Topic Model (NTM)** | Topic modeling | Text | Unsupervised; organizes documents into learned topics |
| **LDA** | Topic modeling | Text | Classical (non-neural) topic modeling, CPU-friendly |
| **K-Nearest Neighbors (KNN)** | Classification/regression | Tabular | Index-based, simple, non-parametric |
| **K-Means** | Clustering | Tabular | Unsupervised grouping |
| **PCA** | Dimensionality reduction | Tabular | Compresses many features into fewer components |
| **Factorization Machines** | Classification/regression on sparse data | Sparse tabular (RecordIO-protobuf) | Good for recommendation-style sparse datasets (e.g., click prediction) |
| **IP Insights** | Anomaly detection on IP usage patterns | Pairs of entity/IP address | Flags unusual login/access patterns |

## Key Takeaways — Built-In Algorithms

- **XGBoost** is the default go-to answer for tabular classification/regression unless the question signals something more specific (time series → DeepAR; sparse recommendation data → Factorization Machines; anomaly detection → Random Cut Forest).
- Recognize the **unsupervised** trio: K-Means (clustering), PCA (dimensionality reduction), RCF (anomaly detection).
- **DeepAR** specifically wants *multiple related* time series, not just one.

---

# Part 5 — Model Training, Tuning, and Evaluation

## 5.1 Deep Learning Fundamentals

Neural networks loosely mimic biological neurons: each artificial neuron takes weighted inputs, sums them, and passes the result through an **activation function** before passing it to the next layer.

| Activation | Shape / behavior | Common use |
|---|---|---|
| Sigmoid | Squashes to (0,1) | Binary classification output layer |
| Tanh | Squashes to (-1,1), zero-centered | Hidden layers (better-centered than sigmoid) |
| ReLU | 0 for negative input, linear for positive | Default choice for hidden layers in most modern networks |
| Leaky ReLU / PReLU | Small non-zero slope for negative input | Fixes ReLU's "dying neuron" problem |
| ELU / Swish | Smooth variants of ReLU | Marginal gains in some architectures |
| Softmax | Converts a vector to a probability distribution | Multi-class classification output layer |

Common network architectures:

- **Feedforward (dense) networks** — the simplest form, fully connected layers, good for general tabular problems.
- **Convolutional Neural Networks (CNNs)** — use sliding filters (convolutions) to detect local spatial patterns, making them the standard for images. Well-known architectures include LeNet-5, AlexNet, GoogLeNet, and ResNet (which introduced "skip connections" to let very deep networks train effectively).
- **Recurrent Neural Networks (RNNs)** — process sequences by maintaining a hidden state carried from one time step to the next, making them historically popular for time series and language. **LSTM** and **GRU** cell designs mitigate RNNs' tendency to suffer from the **vanishing gradient problem** over long sequences (gradients shrink toward zero across many time steps, so the network "forgets" long-range dependencies).
- **Transformers** — replace recurrence with **self-attention**, letting the model weigh the importance of every token relative to every other token directly, in parallel. This parallelism is what let transformer-based models scale to the sizes seen in modern LLMs (BERT, GPT family). Transformers are covered in depth in Part 6.

### Transfer Learning

Rather than training a network from scratch, **transfer learning** starts from a model already trained on a large, general dataset and adapts it to your specific task — by freezing most layers and retraining only the last few, adding new layers on top, or lightly fine-tuning the whole network with a small learning rate. This dramatically reduces the data and compute needed for a new, related task, and is the dominant pattern in both computer vision (starting from ImageNet-pretrained CNNs) and NLP (starting from pretrained transformers).

### Tuning Neural Networks

- **Learning rate** controls how big a step the optimizer takes after each batch. Too high and training oscillates or diverges; too low and training is painfully slow or gets stuck in a poor local minimum.
- **Batch size** — smaller batches add noise that can help generalization but slow training; larger batches train faster per epoch but can generalize worse and need more memory.
- **Regularization** techniques combat overfitting: **dropout** (randomly deactivate a fraction of neurons each training step so the network can't over-rely on any one path) and **early stopping** (halt training once validation performance stops improving).
- **L1 vs. L2 regularization**: L1 (Lasso) adds a penalty proportional to the absolute value of weights and tends to zero out unimportant features (built-in feature selection); L2 (Ridge) penalizes the square of weights and shrinks them smoothly toward zero without eliminating them — useful when you believe most features matter somewhat.

## 5.2 Evaluating Model Performance

![Precision and recall Venn diagram](images/06_precision_recall.png)

*Figure 5.2 — Precision and recall measure different things about a classifier's errors.*


### The Confusion Matrix

|  | Predicted Positive | Predicted Negative |
|---|---|---|
| **Actual Positive** | True Positive (TP) | False Negative (FN) |
| **Actual Negative** | False Positive (FP) | True Negative (TN) |

| Metric | Formula | Answers |
|---|---|---|
| **Recall** (Sensitivity) | TP / (TP + FN) | Of all actual positives, how many did we catch? |
| **Precision** | TP / (TP + FP) | Of everything we flagged positive, how many were right? |
| **Specificity** | TN / (TN + FP) | Of all actual negatives, how many did we correctly rule out? |
| **F1 Score** | 2 × (Precision × Recall) / (Precision + Recall) | Harmonic mean balancing precision and recall |
| **Accuracy** | (TP + TN) / Total | Overall correctness — misleading on imbalanced data |

For a fraud-detection example: missing actual fraud (a false negative) is usually far costlier than flagging a legitimate transaction for review (a false positive) — so you'd optimize for **recall**, accepting lower precision. A spam filter is often the opposite: a false positive (blocking a real email) is more annoying than a false negative, so precision may matter more.

Regression metrics: **RMSE** (Root Mean Squared Error, penalizes large errors heavily, same units as the target), **MAE** (Mean Absolute Error, more robust to outliers), and **R²** (proportion of variance explained by the model, 1.0 is a perfect fit).

**ROC curve and AUC**: the ROC curve plots the True Positive Rate against the False Positive Rate across classification thresholds; **AUC** (Area Under the Curve) summarizes it into a single number — 1.0 is perfect, 0.5 is random guessing. The **Precision-Recall curve** is often more informative than ROC when the positive class is rare (highly imbalanced data), since ROC can look deceptively good even with poor precision in that scenario.

### Ensemble Learning

- **Bagging** (Bootstrap Aggregating) — train many models independently on random subsets (with replacement) of the data and average/vote their predictions; reduces variance. **Random Forest** is the classic example — many decision trees trained on bootstrapped samples.
- **Boosting** — train models sequentially, each one focusing on correcting the errors of the previous ones; reduces bias. XGBoost and LightGBM are boosting algorithms.

## 5.3 Automatic Model Tuning (Hyperparameter Optimization)

SageMaker's **Automatic Model Tuning** runs many training jobs with different hyperparameter combinations and keeps the best:

| Strategy | How it works |
|---|---|
| **Grid Search** | Exhaustively tries every combination in a defined grid |
| **Random Search** | Samples combinations randomly — often finds good results faster than grid search in high-dimensional spaces |
| **Bayesian Optimization** | Builds a probabilistic model of the objective to intelligently choose the next combination to try — more efficient but sequential |
| **Hyperband** | Allocates more resources to promising configurations early, stopping unpromising ones quickly — efficient for large search spaces |

Additional tuning features: **Early Stopping** (abandon a clearly unpromising training job before it finishes), **Warm Start** (reuse knowledge from a previous tuning job — either `IDENTICAL_DATA_AND_ALGORITHM` to continue the same search, or `TRANSFER_LEARNING` to tune a related problem), and resource limits (cap the number of parallel/total training jobs to control cost).

**SageMaker Autopilot** is SageMaker's AutoML capability — given a tabular dataset and a target column, it automatically explores feature engineering, algorithms, and hyperparameters, and produces ranked, explainable candidate models (with SHAP-based explainability built in).

## 5.4 Debugging and Tracking Training

![Underfitting, good fit, and overfitting training curves](images/05_overfitting_curves.png)

*Figure 5.1 — Diagnosing a model's fit from the gap between training and validation loss.*


When a model fails to converge well, a standard diagnostic loop is: check training vs. validation loss curves → diagnose (underfitting shows high loss on both; overfitting shows low training loss but high validation loss; a loss that explodes suggests the learning rate is too high) → adjust (regularization, learning rate, more data, architecture) → retrain.

For tracking experiments and model versions, the modern AWS answer is a combination of:

- **SageMaker Model Registry** — a catalog of trained model versions with approval status, for controlled promotion to production.
- **MLflow** (now integrated with SageMaker AI) — tracks experiments, parameters, metrics, and artifacts for reproducibility and comparison.
- **TensorBoard** (on SageMaker AI) — visualizes training curves and model graphs.
- **Amazon CloudWatch** — for infrastructure-level and custom training metrics.

> **Note:** SageMaker Debugger is now in maintenance mode; AWS's current guidance favors MLflow, TensorBoard on SageMaker AI, and CloudWatch for monitoring training jobs going forward.

### Training Efficiency Techniques

- **Managed Spot Training** — use EC2 Spot capacity for training jobs at up to ~90% savings versus on-demand, with checkpointing to S3 so an interrupted job can resume rather than restart.
- **Warm Pools** — keep compute resources alive between consecutive training jobs to skip repeated provisioning time.
- **Checkpointing** — periodically persist model state to S3 so long jobs can resume after interruption.
- **Distributed training** — for models or datasets too large for one instance/GPU: **data parallelism** (same model, different data shards per device, gradients synchronized — SageMaker's Distributed Data Parallelism Library) and **model parallelism** (the model itself is split across devices because it doesn't fit in one GPU's memory — SageMaker's Model Parallelism Library, supporting techniques like sharded data parallelism, activation checkpointing, and tensor/pipeline parallelism). For truly enormous models, AWS describes techniques like **MiCS** ("Minimize the Communication Scale") and recommends networking features like the **Elastic Fabric Adapter (EFA)** to reduce communication overhead between nodes.

## Key Takeaways — Model Training, Tuning, and Evaluation

- **Precision vs. Recall** trade-off and which one matters depends on the relative cost of false positives vs. false negatives — this is one of the most heavily tested concepts on the exam.
- **L1 = feature selection (sparsity); L2 = smooth shrinkage.**
- **Bagging reduces variance (Random Forest); Boosting reduces bias (XGBoost).**
- Know the four **hyperparameter tuning strategies** (Grid, Random, Bayesian, Hyperband) and when each is appropriate.
- **Data parallelism** = same model copies, split data. **Model parallelism** = split the model itself because it doesn't fit on one device.

---

# Part 6 — Generative AI Model Fundamentals

## 6.1 The Transformer Architecture

![Self-attention mechanism in a transformer](images/07_self_attention.png)

*Figure 6.1 — How Query, Key, and Value vectors combine to produce a context-aware embedding.*


Transformers replaced recurrent architectures as the foundation of modern generative AI because **self-attention** lets every token in a sequence directly weigh its relevance to every other token, without needing to pass information step-by-step through a chain of hidden states — making training massively parallelizable.

The core mechanism: each token's embedding is projected into three vectors — a **Query (Q)**, **Key (K)**, and **Value (V)** — via learned weight matrices. A token's query is compared (dot product) against every other token's key to produce attention *scores*, which are normalized with **softmax** into weights; those weights are then used to compute a weighted sum of all tokens' value vectors, producing an updated, context-aware embedding for each token. **Multi-headed attention** runs several of these attention computations in parallel ("heads"), each potentially learning to focus on different kinds of relationships.

**Masked self-attention** prevents a token from "looking ahead" at tokens that come after it in the sequence — essential for autoregressive generation models like GPT, which must only condition on previously generated tokens.

## 6.2 From Transformers to LLMs

**GPT-style models** are decoder-only transformers: stacks of masked self-attention + feed-forward blocks, trained simply to predict the next token given all previous tokens. Because there's no notion of fixed "input" and "output" — just a stream of tokens — these models can be trained on vast amounts of unlabeled text (it's "learning a language" rather than optimizing for one narrow task). **BERT**, by contrast, is encoder-only and trained with masked-language-modeling (predict a randomly masked token using context from *both* directions); **T5** uses the full encoder-decoder architecture.

Key terminology:

| Term | Meaning |
|---|---|
| **Token** | A numerical unit representing a word or sub-word piece |
| **Embedding** | A vector representation capturing a token's semantic meaning |
| **Context window** | The maximum number of tokens a model can consider at once |
| **Temperature** | Controls randomness of output selection — higher = more random/creative, lower = more deterministic |
| **Top-P (nucleus sampling)** | Only sample from the smallest set of tokens whose cumulative probability exceeds P |
| **Top-K** | Only sample from the K most likely next tokens |
| **Max tokens** | A cap on total tokens generated (or allowed as input) |

## 6.3 Foundation Models and AWS's Options

A **foundation model** is a large, general-purpose model pretrained on broad data, later adapted (via prompting or fine-tuning) to many downstream tasks. Well-known examples include the GPT family (OpenAI), Claude (Anthropic), BERT (Google), LLaMA (Meta), and DALL-E / Stable Diffusion (image generation). On AWS, these are made available through **Amazon Bedrock** (covered in Part 7) and **SageMaker JumpStart**, which lets you quickly deploy pretrained open models (Hugging Face models, Stable Diffusion, and others) directly into a SageMaker notebook or endpoint.

## 6.4 Adapting Foundation Models

| Technique | What it does | When to use |
|---|---|---|
| **Prompt engineering** | Craft better prompts (zero-shot, few-shot, chain-of-thought) with no model changes | Cheapest, fastest, first thing to try |
| **Retrieval-Augmented Generation (RAG)** | Inject retrieved external data into the prompt at inference time | Needs up-to-date or proprietary knowledge without retraining (Part 7) |
| **Fine-tuning** | Continue training on your own labeled prompt/completion pairs | Need the model to reliably follow a style, format, or domain it doesn't do well by default |
| **Continued pre-training** | Keep training on unlabeled domain text | Want the model to "absorb" your domain's vocabulary/content without needing labeled pairs |
| **Low-Rank Adaptation (LoRA)** | Train small added "low-rank" matrices instead of all model weights; merged in at inference | Much cheaper/faster fine-tuning; base model weights stay frozen |
| **Model distillation** | A smaller "student" model is trained on a larger "teacher" model's outputs | Want a cheaper, faster model that approximates a larger one for your specific workload |

**Catastrophic forgetting** is a key risk of fine-tuning: narrowly training on specialized data can measurably degrade a model's broader reasoning, coding, or instruction-following ability. Mitigations include mixing in general-purpose data alongside the specialized data, using a modest learning rate and few epochs, and evaluating both the target task and general capabilities after tuning.

## 6.5 Prompting Techniques

| Technique | Description |
|---|---|
| **Zero-shot** | No examples given — relies on the model's existing broad knowledge |
| **Few-shot** | Provide a handful of example input/output pairs in the prompt |
| **Chain-of-Thought (CoT)** | Explicitly ask the model to reason step by step before answering, improving performance on multi-step problems |

A well-structured prompt typically includes: **instructions** (what to do), **context** (background information), **input data** (the specific content to act on), and an **output indicator** (desired format/length/style). Best practices include being clear and concise, providing context, specifying the desired output format up front, giving example responses, and breaking complex tasks into smaller sub-tasks.

## Key Takeaways — Generative AI Model Fundamentals

- **Self-attention** is the mechanism that lets transformers process sequences in parallel instead of step-by-step like RNNs.
- **GPT = decoder-only** (next-token prediction); **BERT = encoder-only** (masked language modeling); **T5 = encoder+decoder**.
- Know the adaptation ladder from cheapest to most involved: **prompt engineering → RAG → LoRA/fine-tuning → continued pre-training**, and recognize **model distillation** as a *different* goal (a smaller, cheaper model), not a point on that ladder.
- **Temperature/Top-P/Top-K** all control output randomness — don't confuse them with the context window (a hard token limit) or max tokens (an output length cap).

---

# Part 7 — Building Generative AI Applications with Amazon Bedrock

## 7.1 Amazon Bedrock Overview

**Amazon Bedrock** is AWS's fully managed, serverless API for accessing foundation models from AWS (Amazon Titan) and third parties (Anthropic Claude, AI21 Labs Jurassic, Meta Llama, Stability AI, Cohere, and others) through a single, consistent interface — without managing any infrastructure. Third-party model usage is billed through AWS at the provider's own rates. Bedrock exposes several API surfaces: `bedrock` (manage/deploy/train models), `bedrock-runtime` (run inference — Converse, InvokeModel, and their streaming variants), `bedrock-agent` (manage agents and knowledge bases), and `bedrock-agent-runtime` (invoke agents and knowledge bases).

Before using any model, you must request **model access** in the console — Amazon's own Titan models are approved near-instantly, while third-party models may require a short additional approval step. Access is controlled through IAM (`AmazonBedrockFullAccess`/`AmazonBedrockReadOnly` or custom least-privilege policies). For authentication, **IAM roles with temporary credentials** are the production-recommended approach (supports least privilege, no long-lived secrets); **Bedrock API keys** are a simpler bearer-token mechanism better suited to quick development and experimentation, with long-term keys discouraged for production use.

## 7.2 Customizing Models in Bedrock

- **Fine-tuning ("Custom Models")** — supported for select models (e.g., Titan, Cohere, Meta); provide labeled prompt/completion pairs (text models) or image/description pairs (image models), typically staged through S3; can use a VPC and PrivateLink for sensitive training data.
- **Continued pre-training** — feed unlabeled text to familiarize a model with your domain, without needing labeled examples.
- **Model distillation in Bedrock** — a "teacher" foundation model generates high-quality synthetic responses to a representative set of prompts; a smaller "student" model is then fine-tuned on that synthetic data, producing a cheaper, lower-latency model retaining task-specific quality. Good data preparation starts with prompts that genuinely represent your production workload (covering typical cases, edge cases, and domain variety), followed by validating the teacher-generated data before training the student.

## 7.3 Retrieval-Augmented Generation (RAG)

![Retrieval-Augmented Generation architecture](images/08_rag_architecture.png)

*Figure 7.1 — The RAG flow: offline indexing of source documents plus query-time retrieval and generation.*


RAG addresses two core LLM limitations — stale knowledge and hallucination — by retrieving relevant information from an external data source at query time and inserting it into the prompt, rather than relying solely on what the model memorized during training. The tradeoff: RAG adds architectural complexity, is sensitive to prompt templates and chunking choices, remains non-deterministic, and does not eliminate hallucination entirely (it reduces it when the retrieved data is relevant, but a poor retrieval still produces a poor — if more "grounded-sounding" — answer).

### Embeddings and Vector Stores

An **embedding** is a numeric vector representation of a piece of content, positioned in a high-dimensional space such that semantically similar items sit close together. A **vector database** stores content alongside its embeddings and lets you query for the nearest neighbors to a given vector — this is **vector search**. AWS options include a dedicated, serverless **Amazon S3 Vectors** (up to ~90% cheaper than alternatives, strongly consistent, but with higher query latency — AWS recommends a tiered approach pairing S3 Vectors with OpenSearch for performance-critical queries), **Amazon OpenSearch Service** (the traditional default backing Bedrock Knowledge Bases, supporting both semantic/vector search and hybrid keyword+vector search), and **Amazon Aurora with the pgvector extension** (useful when you want structured relational data and vectors in the same place).

**Sparse vs. dense embeddings**: sparse vectors (e.g., one-hot encodings) are mostly empty but offer sharper similarity signals; dense vectors are smaller and carry more compressed semantic information, and are what's generally used for modern embedding models. Reducing embedding dimensionality (e.g., Titan's default of 1024+ dimensions) can cut cost, trading off some retrieval precision.

### Chunking Strategies

![Fixed-size, hierarchical, and semantic chunking](images/09_chunking_strategies.png)

*Figure 7.2 — Three ways Bedrock Knowledge Bases can split source documents into retrievable chunks.*


Before storage, source documents must be split ("chunked") into retrievable pieces:

| Strategy | Approach |
|---|---|
| **Fixed-size** | Split by a set number of tokens, with an overlap percentage, generally honoring sentence boundaries (Bedrock's default) |
| **No chunking** | Treat each whole document as one chunk |
| **Hierarchical** | Nested parent/child chunks — search matches on small child chunks for precision, then returns the larger parent chunk for fuller context |
| **Semantic chunking** | Use a foundation model to split based on actual semantic shifts in the content rather than arbitrary size, at a cost (billed for the FM call) |

### Bedrock Knowledge Bases

Bedrock **Knowledge Bases** manage the RAG pipeline end-to-end: ingest documents from S3 (or connectors like web crawlers, Confluence, Salesforce, SharePoint), chunk them, embed them with a chosen embedding model (Titan or Cohere), and store/index them in a vector store. New or changed source content can trigger re-ingestion (`StartIngestionJob`) via an event (e.g., Lambda triggered by an S3 event) or on a schedule; a refresh should only be considered complete once ingestion finishes *and* retrieval quality has been validated.

You can also improve relevance with **metadata filtering** (tagging chunks with attributes like section, topic, or access level so retrieval can filter or rank on them) and **re-ranker models** (a second pass that re-scores and re-orders retrieved chunks by relevance to the query before they reach the generation model).

### Bedrock Guardrails

**Guardrails** provide configurable content controls applied independently of RAG or fine-tuning: word/topic filtering, profanity filtering, PII detection/masking, and a **contextual grounding check** that measures how well a generated response is actually supported by the retrieved context (helping catch hallucination) along with its relevance to the query. Guardrails can be attached to models, agents, and knowledge bases, and you can configure a custom "blocked message" response.

## 7.4 LLM Agents

An **LLM agent** extends a foundation model with **tools** (functions it can call), **memory** (short-term conversational context plus long-term stored facts/preferences), and a **planning** capability to break a request into sub-steps and decide which tools to invoke. Tools are typically defined with a name, description, parameters (as JSON schemas, or OpenAPI/Smithy specs), and the description is what the model actually uses to decide when and how to invoke the tool.

**Amazon Bedrock AgentCore** is AWS's current platform for building and operating agents at scale, serverlessly, and — notably — it is **framework-agnostic**: it works with Strands (AWS's own agent framework), LangGraph/LangChain, CrewAI, the OpenAI Agents SDK, or others. Key components:

![Amazon Bedrock AgentCore components](images/10_agentcore_architecture.png)

*Figure 7.3 — AgentCore's Runtime, Memory, Gateway, Identity, Policy, and Evaluations components around an agent.*


- **AgentCore Runtime** — serverless endpoints for your deployed agent.
- **AgentCore Gateway** — converts Lambda functions and APIs into standardized **MCP (Model Context Protocol)** tools that agents can call; manages the associated OAuth/credential security.
- **AgentCore Identity** — a central store for an agent's own identities and credentials for accessing external tools/services (distinct from end-user identity/OAuth).
- **AgentCore Memory** — short-term (session/chat history) and long-term (extracted insights, summaries, preferences) memory storage.
- **AgentCore Policy** — fine-grained, deny-by-default authorization for tool calls, written in the Cedar policy language, with an enforce mode and a log-only (test) mode.
- **AgentCore Evaluations** — assesses agent quality (task success, consistency, edge-case handling) with built-in metrics like correctness, helpfulness, faithfulness, and harmfulness, visualized through CloudWatch.
- **Built-in tools** — a Browser Tool (controls a web browser) and a Code Interpreter (runs code in an isolated sandbox for calculations or chart generation) ship out of the box.

> Note: **Bedrock Agents** (the earlier, Bedrock-native agent system) is now considered legacy for new customers — AWS recommends building new agents on AgentCore, and provides a migration path (`agentcore create --type import`) for existing Bedrock Agents.

### Multi-Agent Patterns

| Pattern | Description |
|---|---|
| **Orchestrator–workers** | An orchestrator decomposes a task and delegates to specialized worker agents; a synthesizer combines results |
| **Routing** | A router LLM picks exactly one specialized agent/model to handle the request |
| **Parallelization (sectioning/voting)** | Independent sub-tasks run in parallel and are aggregated, or the same task is run multiple times (different models/prompts) and the results vote |
| **Prompt chaining** | A fixed sequence of LLM calls, each processing the prior one's output, with optional quality "gates" |
| **Evaluator–optimizer** | One LLM generates a response; another evaluates it and feeds back corrections iteratively |

Use multiple, specialized agents when a single agent has too many tools to reliably choose between, or when a single prompt's conditional logic becomes unmanageably complex — otherwise, a simpler single-agent or deterministic workflow is preferable.

## 7.5 The Model Context Protocol (MCP)

**MCP** is an open, standardized protocol (JSON-RPC 2.0 over stdio or HTTP streaming) for connecting AI applications to external tools, data sources, and prompts — described by Anthropic as "a USB-C port for AI applications." MCP servers can be deployed on AWS Lambda (lightweight/stateless), ECS/Fargate (more complex, stateful tools), or exposed through API Gateway, and most agent SDKs (including Strands) can call external MCP servers directly.

## 7.6 Evaluating and Optimizing Generative AI Applications

Because foundation model output is non-deterministic, evaluation compares quality against criteria rather than exact string matches. Common automated metrics:

| Metric | Measures | Typical use |
|---|---|---|
| **ROUGE** | Recall-oriented n-gram/sequence overlap | Summarization |
| **BLEU** | Precision-oriented n-gram overlap, with a brevity penalty | Machine translation |
| **BERTScore** | Semantic similarity using embeddings (less sensitive to paraphrasing than ROUGE/BLEU) | General text-generation quality |

**Amazon Bedrock Model Evaluations** supports automatic evaluation (built-in metrics across many task types), human evaluation (your own team or AWS-managed reviewers), and **LLM-as-a-judge** (a separate "judge" model scores outputs against a prompt dataset), plus dedicated RAG evaluation jobs that can measure retrieval-only quality or end-to-end retrieve-and-generate quality (correctness, completeness, coherence).

For cost and latency optimization: use the smallest model that meets quality requirements (especially for pre-processing tasks like summarization or classification that don't need top-tier reasoning); apply **intelligent/dynamic prompt routing** to send simple queries to smaller models and complex ones to larger models; use **CountTokens** to estimate cost before inference; apply **context window optimization** (limit retrieved chunks, filter by metadata, summarize older conversation history) and **response size controls** (`maxTokens`, explicit length instructions, structured/JSON output); and use **provisioned throughput** for consistent, high-volume workloads versus on-demand pricing for variable traffic.

## Key Takeaways — Building GenAI Applications with Bedrock

- **RAG ≠ fine-tuning**: RAG injects fresh/external knowledge at query time without changing model weights; fine-tuning changes the model itself. They solve different problems and can be combined.
- Know the **chunking strategy** tradeoffs — fixed-size is simplest/cheapest; hierarchical improves both precision and context; semantic is the most accurate but costs extra FM calls.
- **Guardrails enforce runtime policy; Evaluations measure quality** — the exam likes to test that these are complementary, not substitutes for each other.
- **AgentCore is framework-agnostic** and works with any agent SDK — it is not limited to "Bedrock-native" agents, which are themselves being deprecated for new builds.
- Recognize the multi-agent patterns by name and purpose (orchestrator-workers, routing, parallelization, prompt chaining, evaluator-optimizer).

---

# Part 8 — Machine Learning Operations (MLOps)

## 8.1 Deploying Models for Inference

| Inference option | Best for | Key traits |
|---|---|---|
| **Real-time endpoints** | Low-latency, interactive workloads | Persistent, always-on endpoint; pay for provisioned capacity |
| **Serverless Inference** | Infrequent or unpredictable traffic | No infrastructure management, scales to zero, tolerates cold starts |
| **Asynchronous Inference** | Large payloads (up to 1 GB) or long processing times without hard real-time needs | Queues requests, processes them async, near-real-time result delivery |
| **Batch Transform** | Scoring a large, known dataset all at once, no persistent endpoint needed | Most cost-efficient for offline, bulk scoring |

**Multi-model and multi-container endpoints** let you host several models behind a single endpoint (each with its own scaling via **SageMaker Inference Components**), reducing idle infrastructure cost when you have many low-traffic models. **SageMaker Neo** compiles/optimizes trained models for specific target hardware (including Inferentia chips), improving inference performance and reducing footprint.

### Safe Deployment Patterns

![All-at-once, canary, and linear deployment traffic shifts](images/11_deployment_strategies.png)

*Figure 8.1 — Deployment Guardrails traffic-shifting strategies, from fastest/riskiest to most gradual.*


- **Production Variants** — route a configurable percentage of live traffic to a new model version ("variant weight"), ramping it up as confidence grows; enables A/B testing against real-world traffic rather than relying solely on offline validation.
- **Shadow Variants / Shadow Testing** — send a copy of live traffic to a candidate model *without* affecting what users actually see, so you can compare its performance safely before promoting it.
- **Deployment Guardrails** — control the traffic shift strategy during a blue/green deployment: **All-at-once** (fastest, highest risk), **Canary** (small percentage first, then the rest), or **Linear** (gradual, evenly spaced steps) — each with automatic rollback if health checks fail.

## 8.2 Containers for ML

All SageMaker models run inside **Docker containers** — pre-built (scikit-learn, Spark ML, TensorFlow, PyTorch, MXNet) or fully custom. This is what lets SageMaker support literally any language or runtime: as long as your code is packaged correctly, SageMaker doesn't care what's inside. Containers are stored in **Amazon ECR** (Elastic Container Registry).

A SageMaker **training container** expects a specific directory structure under `/opt/ml` (`input/config` for hyperparameters and resource config, `input/data/<channel>` for training data, `model` for output artifacts, `code` for your scripts, and `output/failure` for error details); a **deployment/inference container** is simpler, expecting just `model/<model files>`. The **SageMaker Training Toolkit** and **Inference Toolkit** (installed via `pip install sagemaker-training` / `sagemaker-inference`) adapt a base image to this structure, and environment variables like `SAGEMAKER_PROGRAM` and `SM_MODEL_DIR` wire your code into SageMaker's expectations.

### Container Orchestration on AWS (General Compute, Not ML-Specific)

| Service | What it is | Notes |
|---|---|---|
| **Amazon ECS** | AWS's own container orchestrator | EC2 launch type (you manage instances + ECS Agent) or Fargate launch type (fully serverless) |
| **Amazon EKS** | Managed Kubernetes | Best when you're already standardized on Kubernetes or need to be cloud-agnostic |
| **AWS Fargate** | Serverless compute for containers | Works with both ECS and EKS — no EC2 instances to manage |
| **Amazon ECR** | Private (and public) Docker image registry | Backed by S3, access controlled by IAM, supports vulnerability scanning |
| **AWS Batch** | Fully managed batch computing | Dynamically provisions EC2/Spot capacity sized to the job; the right choice for arbitrary (non-ETL) batch compute jobs, as opposed to Glue which is specifically for Spark-based ETL |

## 8.3 Infrastructure as Code

- **AWS CloudFormation** — declarative JSON/YAML templates describing your desired infrastructure; CloudFormation determines creation order and dependencies for you. Supports nearly all AWS resources, including SageMaker resources (e.g., `AWS::SageMaker::Model`).
- **AWS CDK (Cloud Development Kit)** — define infrastructure using a real programming language (TypeScript, Python, Java, .NET); `cdk synth` compiles your code down to a CloudFormation template. CDK is preferred when you want to deploy application code (like Lambda functions) alongside the infrastructure that hosts it, in one unit.
- **AWS SAM** — a simpler, YAML-based, serverless-focused alternative to raw CloudFormation, best for quickly standing up Lambda-centric applications; SAM CLI can even locally test a CDK app once you've run `cdk synth`.

## 8.4 CI/CD for ML and AI

| Service | Role |
|---|---|
| **AWS CodeCommit** | Managed private Git repository (source stage) |
| **AWS CodeConnections** | Managed connections to third-party Git providers (GitHub, GitLab, Bitbucket) so CodePipeline never needs stored third-party credentials |
| **AWS CodeBuild** | Compiles code, runs tests, produces deployable build artifacts |
| **AWS CodeDeploy** | Automates deployment to EC2 instances or on-premises servers |
| **AWS CodePipeline** | Orchestrates the full build → test → deploy pipeline across the above services |

A key MLA-C02 nuance: **AI applications introduce versioned artifacts beyond source code** — prompt templates (tracked via Bedrock Prompt Management), trained/custom models (SageMaker Model Registry, MLflow), agent configurations (Bedrock agent versions/aliases), and knowledge-base/retrieval configuration. A mature CI/CD pipeline treats *all* of these as first-class, versioned, tested artifacts, only promoting approved versions to production, with automatic rollback to a known-good version when validation fails. For generative AI specifically, this includes **prompt/model regression testing** — running every candidate prompt or model version against a fixed, held-out evaluation dataset and blocking deployment if quality scores (correctness, relevance, safety) fall below a threshold, rather than relying on exact-output-string comparisons.

## 8.5 Workflow Orchestration

| Service | Best for |
|---|---|
| **AWS Step Functions** | Visual, JSON-defined state machines with built-in error handling/retries, waits, parallel branches, and a `Map` state for running the same steps over every item in a dataset — a natural fit for orchestrating a sequence of SageMaker jobs (train → tune → evaluate → deploy) |
| **Amazon EventBridge** | Event-driven triggers (schedule/cron, or react to a specific AWS service event) that can kick off Lambda functions, Step Functions, or send SQS/SNS messages |
| **Amazon MWAA (Managed Workflows for Apache Airflow)** | Python-defined DAGs (Directed Acyclic Graphs) for complex, batch-oriented workflow orchestration — common for multi-step ETL/ML pipeline coordination when you already use or prefer Airflow |
| **SageMaker Pipelines / SageMaker Projects** | SageMaker Studio's native, built-in CI/CD and pipeline orchestration specifically for the ML lifecycle (build → train → evaluate → deploy → monitor), backed by code repositories |

## 8.6 Data Lakes and Governance with Lake Formation

**AWS Lake Formation** sits on top of Glue to simplify setting up a secure, governed data lake: it handles loading and cataloging data, partitioning, encryption/key management, fine-grained access control (down to column, row, or even cell level via **Data Filters**), and auditing. **Governed Tables** add ACID transaction support across tables stored in S3, including streaming writes (e.g., from Kinesis) and automatic storage compaction. Lake Formation itself has no direct cost — you pay only for the underlying Glue, S3, EMR, Athena, or Redshift usage.

## 8.7 Model Monitoring and Drift Detection

![Production ML monitoring and drift detection loop](images/13_monitoring_drift.png)

*Figure 8.2 — Establishing a baseline, comparing production data against it, and responding to drift.*


- **Data drift** — the statistical distribution of production inputs diverges from the data the model was trained/validated on. Detecting drift doesn't automatically mean accuracy has dropped, but it's a signal the model may now be operating outside its validated range.
- **Model quality drift** — the model's actual prediction quality (accuracy, precision, recall, etc.) degrades over time, though measuring this often requires ground-truth labels that only become available later (delayed feedback).

A typical monitoring architecture: establish a **baseline** from training/reference data (feature distributions, performance metrics) → continuously compute statistics on production inference data → compare against the baseline with statistical tests/thresholds → alert when a threshold is exceeded → investigate and respond (check upstream data, retrain, adjust preprocessing, replace the model, or roll back). What to monitor spans four layers: **infrastructure** (latency, errors, utilization), **input data** (missing/malformed features, distribution shifts), **model quality** (output distributions, accuracy once labels arrive), and **response/business** (dashboards, alerts, downstream investigation).

> **Note:** SageMaker Model Monitor is now in maintenance mode (no new features planned). AWS's current guidance favors reference solutions built on **MLflow** and **Evidently AI** for drift/quality reporting, combined with **CloudWatch** (custom metrics, dashboards, alarms, anomaly detection) and **QuickSight** (monitoring/governance dashboards).

## Key Takeaways — MLOps

- Match the inference pattern to the traffic shape: **real-time** (always-on, low latency) vs. **serverless** (spiky/infrequent) vs. **async** (large payloads, can wait) vs. **batch transform** (bulk, offline, no endpoint needed).
- **Canary vs. Linear vs. All-at-once** deployment guardrails are a classic "which strategy for this risk tolerance" exam question.
- AI-specific CI/CD must version **prompts, models, agent configs, and retrieval configuration** — not just source code.
- **Data drift ≠ automatically worse accuracy** — it's a signal to investigate, not a verdict by itself.
- SageMaker Model Monitor and SageMaker Debugger are both in maintenance mode — the exam's current-state answer leans on MLflow, Evidently AI, and CloudWatch.

---

# Part 9 — Security, Identity, and Compliance

## 9.1 IAM Fundamentals

**IAM (Identity and Access Management)** is AWS's global service for controlling who can do what. Core concepts:

- **Users** represent people; **Groups** contain only users (never other groups); a user can belong to multiple groups or none.
- **Policies** are JSON documents attached to users, groups, or roles, each containing one or more **statements** with: `Effect` (Allow/Deny), `Action` (the API calls covered), `Resource` (what it applies to), and optionally `Condition` (when it applies).
- **IAM Roles** let AWS services (EC2, Lambda, SageMaker, CloudFormation) — or other trusted principals — assume a set of temporary permissions, rather than embedding long-lived credentials.
- **The principle of least privilege**: grant only the permissions a task genuinely needs; it's reasonable to start broader during development and tighten once you understand the actual access pattern. **IAM Access Analyzer** can generate least-privilege policies based on observed access activity.
- **MFA (Multi-Factor Authentication)** combines something you know (password) with something you have (a virtual authenticator app, hardware key fob, or U2F security key) — critical for root and privileged accounts, since a leaked password alone then isn't enough to compromise the account.

## 9.2 Protecting SageMaker Workloads

- **Encryption at rest**: AWS KMS integrates with SageMaker notebooks and all job types (training, tuning, batch transform, endpoints) — everything under `/opt/ml/` and `/tmp` can be KMS-encrypted; S3 (for training data and model artifacts) supports the same.
- **Encryption in transit**: all SageMaker traffic supports TLS/SSL by default; **inter-node (inter-container) traffic encryption** can optionally be enabled for distributed training jobs for extra protection of data moving between nodes, at some cost to training speed.
- **VPC isolation**: training jobs run inside a VPC; for maximum isolation you can disable internet access on notebooks and training/inference containers, but this requires VPC endpoints (PrivateLink) or a NAT Gateway for SageMaker to still reach S3 and other needed services — full "network isolation" blocks S3 access entirely unless specifically configured around.
- **IAM permissions**: granular actions like `CreateTrainingJob`, `CreateModel`, `CreateEndpointConfig`; AWS provides predefined policies (`AmazonSageMakerFullAccess`, `AmazonSageMakerReadOnly`, a `DataScientist` policy, etc.) as starting points to then narrow down.
- **Logging/monitoring**: CloudWatch captures endpoint invocation/latency metrics and infrastructure health; CloudTrail records every API call made against SageMaker by users, roles, and services, for audit purposes.

## 9.3 KMS and Encryption Concepts

| Encryption type | Who encrypts/decrypts | Example |
|---|---|---|
| **In-transit (TLS/SSL)** | Both ends, over the network | HTTPS |
| **Server-side, at rest** | The AWS service, using a managed key | S3 SSE-S3/SSE-KMS |
| **Client-side** | The client application only — the server never sees plaintext | Encrypt before upload, decrypt after download |

**AWS KMS (Key Management Service)** is the backbone of "encryption" across nearly every AWS service. Key types: **symmetric** (a single key for both encrypt and decrypt — most AWS-integrated encryption uses this, and you never get the raw key, only API access to use it) and **asymmetric** (public/private key pairs for encrypt/decrypt or sign/verify, useful when encryption must happen outside AWS by parties who can't call the KMS API). Key categories by cost: AWS-owned keys (free), AWS-managed keys (free, e.g., `aws/s3`), and customer-managed keys (created or imported, ~$1/month plus per-API-call charges) — customer-managed keys support configurable automatic rotation, while AWS-managed keys rotate automatically every year, and imported keys only rotate manually.

## 9.4 Other Key Security Services

| Service | Purpose |
|---|---|
| **Amazon Macie** | Uses ML to automatically discover and alert on sensitive data (like PII) stored in S3 |
| **Amazon Inspector** | Automated vulnerability scanning for EC2 instances, container images pushed to ECR, and Lambda functions |
| **AWS Secrets Manager** | Stores and automatically rotates secrets (e.g., database credentials), with native RDS integration and multi-region replication for DR scenarios |
| **AWS Config** | Tracks configuration changes and evaluates resources against compliance rules over time, with optional auto-remediation via SSM Automation |
| **AWS CloudTrail** | Logs every API call/management event across your account, globally, for audit — "if a resource was deleted, check CloudTrail first" |

## 9.5 Networking Fundamentals for ML Workloads

![VPC public and private subnets](images/12_vpc_network.png)

*Figure 9.1 — A VPC with public (internet-facing) and private (isolated) subnets for ML workloads.*


| Concept | Role |
|---|---|
| **VPC** | Your own isolated private network (regional) |
| **Subnet** | A network partition tied to a specific Availability Zone; public (internet-routable) or private |
| **Internet Gateway** | Gives a VPC's public subnets a path to the internet |
| **NAT Gateway** | Gives private-subnet resources *outbound* internet access without being directly reachable from it |
| **Security Group** | Stateful firewall at the instance/ENI level — allow rules only |
| **Network ACL (NACL)** | Stateless firewall at the subnet level — supports both allow and deny rules |
| **VPC Peering** | Private connection between two VPCs with non-overlapping CIDRs; not transitive |
| **VPC Endpoint** (Gateway or Interface) | Private, in-VPC access to an AWS service without traversing the public internet |
| **AWS PrivateLink** | The most secure/scalable way to expose a service privately to many consumer VPCs, without peering, without exposing it to the internet |
| **Site-to-Site VPN** | Encrypted connection between on-premises and AWS over the public internet |
| **AWS Direct Connect** | Dedicated private physical connection between on-premises and AWS (faster, more consistent, but takes time to provision) |

Understanding these matters for ML specifically because SageMaker notebooks, training jobs, and inference endpoints can all be locked down inside a private VPC for compliance-sensitive (e.g., FedRAMP/FISMA) workloads — exactly the kind of environment federal-client ELK/ML infrastructure typically runs in.

## Key Takeaways — Security, Identity, and Compliance

- **Security Groups are stateful and instance-level; NACLs are stateless and subnet-level** — a frequently tested distinction.
- **KMS symmetric keys** back nearly all "encryption" questions involving an AWS-integrated service; you never retrieve the raw key, only invoke the API to use it.
- **PrivateLink** is the answer when a question asks for the most secure, scalable way to expose a service to many VPCs without peering or internet exposure.
- Know which service answers which audit question: **CloudTrail** = "who did what API call," **Config** = "how did this resource's configuration/compliance change over time," **CloudWatch** = "how is this performing right now."

---

# Part 10 — Management and Governance

## 10.1 Amazon CloudWatch

CloudWatch is AWS's native observability service: **metrics** (numeric time-series data, organized into namespaces, with up to 30 dimensions each), **alarms** (trigger on threshold breaches — states are OK, INSUFFICIENT_DATA, or ALARM; can stop/terminate/reboot/recover an EC2 instance, trigger Auto Scaling, or notify via SNS), **composite alarms** (combine multiple alarms with AND/OR logic to reduce alert noise), and **Logs** (log groups and streams, with configurable retention, encrypted by default, exportable to S3/Kinesis/Lambda/OpenSearch). **CloudWatch Logs Insights** provides a purpose-built query language for searching and aggregating log data across multiple log groups and accounts. **CloudWatch Metric Streams** can continuously stream metrics in near-real-time to Kinesis Data Firehose (and onward to S3, Redshift, OpenSearch, or third-party observability tools like Datadog or Splunk) for cases where the native CloudWatch console isn't the right analysis surface.

For Bedrock/generative AI workloads specifically, CloudWatch tracks token counts (input/output), time-to-first-token (TTFT) for streaming, invocation counts, latency, and throttling/error rates — the basis for both cost optimization and the "GenAI Observability" dashboards available through AgentCore's Agent Runtime.

## 10.2 AWS CloudTrail

CloudTrail is enabled by default and records a history of every API call made in your account (via console, SDK, CLI, or AWS services themselves) as **management events** (configuring resources — logged by default) or **data events** (high-volume operations like S3 object-level access or Lambda invocations — not logged by default due to volume/cost). **CloudTrail Insights** analyzes management events to establish a behavioral baseline and then flags unusual patterns (e.g., bursts of IAM changes, hitting service limits). Events are retained for 90 days natively; for longer retention, route logs to S3 and query with Athena.

## 10.3 AWS Config

AWS Config focuses on **configuration state and compliance over time** rather than who-did-what: it answers questions like "is there unrestricted SSH access anywhere in my account?" or "how has this load balancer's configuration changed?" Config Rules (75+ AWS-managed, or custom rules backed by Lambda) can be evaluated on every configuration change or on a schedule, and — critically — **Config does not itself block or deny actions**; it can trigger automated remediation (via SSM Automation documents) or notifications (via EventBridge → SNS/Lambda/SQS), but it's an observe-and-react tool, not a preventive control.

| | CloudWatch | CloudTrail | Config |
|---|---|---|---|
| **Answers** | How is it performing? | Who did what, when? | How has its configuration/compliance changed? |
| **Scope** | Metrics, logs, alarms, dashboards | API call history (global service) | Resource configuration snapshots, per region |

## 10.4 AWS X-Ray

X-Ray provides distributed tracing across microservice architectures — following a single request's path end-to-end through Lambda, API Gateway, ECS, ELB, EC2, and more, visualized as a service map. It's especially valuable for pinpointing which specific service in a chain is the bottleneck or source of an error, something traditional per-service CloudWatch logs struggle to show on their own.

## 10.5 Amazon QuickSight

QuickSight is AWS's serverless business intelligence and visualization service, pulling from Redshift, RDS/Aurora, Athena, S3 files, and more, accelerated by **SPICE** (an in-memory, columnar caching engine giving each user 10 GB by default). It includes built-in **ML Insights** (anomaly detection, forecasting, auto-generated narratives) and a natural-language Q&A feature (**Quicksight Q**). QuickSight is intended for ad-hoc exploration and dashboards, not as an ETL tool (use Glue) or for highly rigid, canned reporting (though **Paginated Reports** now cover that case too).

## 10.6 Cost Management

- **AWS Budgets** — set spending/usage thresholds and alert (via SNS) when exceeded; covers cost, usage, reservation, and savings-plan budgets.
- **AWS Cost Explorer** — visualize and analyze historical cost/usage at various granularities, forecast up to 18 months ahead, and evaluate Savings Plan options.
- **AWS Trusted Advisor** — automated, no-install account checks across cost optimization, performance, security, fault tolerance, service limits, and operational excellence (full check set requires a Business or Enterprise support plan).

For generative AI workloads specifically, the main cost drivers are **foundation model inference** (billed per input/output token — model choice and provisioned-vs-on-demand pricing mode both matter), **embeddings** (every call consumes model resources; high-volume re-embedding or oversized vector dimensions raise cost), and **vector store** sizing (storage, dimensions, and query capacity all bill) — and critically, **agentic workflows multiply cost**, since a single user request can trigger many chained model calls, retrievals, and tool invocations.

## Key Takeaways — Management and Governance

- **CloudWatch = performance; CloudTrail = who did what; Config = configuration/compliance drift** — this three-way distinction is heavily tested.
- **Config does not prevent actions** — it only detects, reports, and can trigger remediation after the fact.
- **X-Ray** is specifically for tracing a request across distributed/microservice architectures, not a replacement for CloudWatch metrics or logs.
- Cost in generative AI workloads compounds quickly through **agentic** patterns — always optimize cost alongside quality and latency, not in isolation.

---

# Part 11 — ML and AI System Architecture Best Practices

## 11.1 Responsible AI: Core Dimensions

AWS frames Responsible AI around eight core dimensions: **Fairness**, **Explainability**, **Privacy and Security**, **Safety**, **Controllability**, **Veracity and Robustness**, **Governance**, and **Transparency**. These aren't abstract ideals — each maps to concrete tooling and practices covered elsewhere in this guide.

### Responsible AI for Traditional ML

A practical workflow: check training data for bias and quality issues → train the model → explain and evaluate it → deploy with human review where risk/uncertainty justifies it → monitor it in production. The relevant techniques (covered in earlier sections) include bias/fairness metrics (CI, DPL, KL/JS Divergence, etc.), SHAP for explaining predictions, and experiment tracking via SageMaker AI's MLflow integration for reproducibility and auditability.

> **Note:** Several of the services historically associated with this workflow — **SageMaker Clarify** (bias/explainability), **SageMaker Model Monitor**, **Amazon Augmented AI (A2I)** (human review workflows), and **Role Manager** — are now in maintenance mode. AWS's current recommended approach layers MLflow (experiment/model tracking), production monitoring via CloudWatch/QuickSight, and human-review patterns built from first principles (API Gateway + Lambda + DynamoDB, for example) rather than a single dedicated service.

### Responsible AI for Generative AI

![Evaluation vs. guardrails for generative AI](images/14_responsible_ai.png)

*Figure 11.1 — Evaluation measures behavior before deployment; guardrails enforce policy at runtime.*


Two complementary layers apply here:

1. **Evaluation** — measure model and application behavior against an evaluation dataset using Amazon Bedrock Model Evaluations (automated metrics, human evaluation, or LLM-as-a-judge), assessing correctness, relevance, safety, and bias for your specific workload.
2. **Runtime safeguards** — Bedrock Guardrails enforce safety and policy on *every* request in production (content filters, denied topics, sensitive-information protection), independent of how the model was evaluated beforehand.

**Evaluation measures behavior; guardrails enforce policy at runtime — responsible generative AI needs both, and one does not substitute for the other.** Ongoing production monitoring remains essential even after deployment, since quality, safety, and bias characteristics can shift as models, prompts, retrieved data, or user behavior change over time; Amazon Macie can help by continuously discovering sensitive data that may have ended up in S3-based knowledge sources.

## 11.2 The AWS Well-Architected Machine Learning Lens

AWS publishes a **Machine Learning Lens** for the Well-Architected Tool — essentially a structured interview (and accompanying whitepaper) that walks you through how your ML workload is architected and flags where it diverges from AWS's recommended practices, across the familiar Well-Architected pillars (operational excellence, security, reliability, performance efficiency, cost optimization, and sustainability) as applied specifically to ML workloads.

## 11.3 Human-in-the-Loop Patterns

Even without a dedicated managed service, human review remains an important pattern: a low-tech version simply surfaces AI output for a person to approve/edit before it's acted on ("human augmentation" — AI drafts, humans refine); a more systematic version routes only uncertain or high-risk cases to human review based on confidence scores or defined escalation criteria, while confident/low-risk cases proceed automatically. Captured human feedback (approve/reject, preference between variants) can itself be stored (e.g., in DynamoDB) and used to measure which model version or prompt variant performs best in practice.

## Key Takeaways — ML Best Practices

- Know the eight **Responsible AI dimensions** at least by name: Fairness, Explainability, Privacy & Security, Safety, Controllability, Veracity & Robustness, Governance, Transparency.
- For generative AI, remember the two-layer model: **Evaluation (measures) vs. Guardrails (enforces)** — tested in multiple forms throughout the course material.
- SageMaker Clarify, Model Monitor, and A2I being in maintenance mode is a recurring theme across this exam version — the "current, go-forward" answer usually involves MLflow, CloudWatch/QuickSight, and Bedrock-native tooling (Guardrails, Model Evaluations) instead.

---

# Part 12 — Exam Preparation

## Format at a Glance

- **130 minutes**, 65 scored multiple-choice/multiple-response questions (plus unscored trial questions mixed in, indistinguishable from scored ones).
- Scaled score of 100–1000; passing score is 720.
- Cost: $150 USD (check AWS's site for current pricing/availability by region).
- Prerequisite knowledge assumed: hands-on experience with SageMaker AI, AWS data services (S3, Glue, Athena), and — in this MLA-C02 version — meaningful exposure to Amazon Bedrock and generative AI concepts.

## Strategy

- **Pace yourself** — roughly two minutes per question; if a question is taking much longer, make your best guess, flag it, and return if time remains.
- **Use process of elimination** — AWS exam distractors are usually plausible-sounding but technically wrong in a specific, learnable way (wrong service for the use case, right service but wrong feature/mode, or a deprecated/maintenance-mode answer dressed up as current). Eliminating two clearly wrong answers often leaves a toss-up you can reason through.
- **Watch for "maintenance mode" traps** — this exam version frequently rewards knowing that SageMaker Ground Truth, Mechanical Turk, Debugger, Model Monitor, Clarify, and Amazon A2I are maintenance-mode services, with AWS steering you toward their recommended current-generation alternatives.
- **Read for what's actually being optimized** — many scenario questions hinge on a single constraint (lowest cost, lowest latency, least operational overhead, highest security) that determines which otherwise-correct-sounding service is the *best* answer.
- **Know your metrics cold** — Precision/Recall/F1, RMSE/MAE/R², and the generative-AI evaluation metrics (ROUGE/BLEU/BERTScore) come up repeatedly in different disguises.

## What to Review the Night Before (Quick-Hit List)

- S3 storage class table (availability, AZ count, minimum duration)
- Precision vs. Recall vs. F1, and when each matters more
- SageMaker built-in algorithm recognition table
- RAG architecture and chunking strategies
- Bedrock Guardrails vs. Model Evaluations
- Deployment strategies (Canary/Linear/All-at-once) and Shadow Testing
- CloudWatch vs. CloudTrail vs. Config
- Security Groups vs. NACLs
- Data vs. model quality drift

## Exam-Day Logistics

- Arrive (or log in, for online proctoring) early; have required ID ready.
- You generally cannot bring personal items into the testing room; note-taking materials (paper/dry-erase board) are typically provided.
- Use the flag-for-review feature liberally on anything you're not fully confident about, and revisit flagged questions if time allows at the end.
- Stay calm — a passing score does not require a perfect one; a handful of maintenance-mode trivia questions you miss won't sink an otherwise solid understanding of the material.

## Further Official Resources

- AWS Certification exam guide: `aws.amazon.com/certification/certified-machine-learning-engineer-associate`
- AWS Skill Builder exam-prep learning plan for MLA-C02
- SageMaker AI Developer Guide: `docs.aws.amazon.com/sagemaker/latest/dg/`
- Amazon Bedrock User Guide: `docs.aws.amazon.com/bedrock/`

---

# Glossary of Key Terms

| Term | Definition |
|---|---|
| **Activation function** | A non-linear function applied to a neuron's weighted input, enabling networks to learn non-linear patterns |
| **AgentCore** | AWS's serverless, framework-agnostic platform for deploying and operating AI agents at scale |
| **Attention / self-attention** | The transformer mechanism that lets each token weigh its relevance to every other token in a sequence |
| **Bagging** | Ensemble technique training models independently on bootstrapped data subsets to reduce variance (e.g., Random Forest) |
| **Batch Transform** | SageMaker's offline, bulk inference option against a known dataset, with no persistent endpoint |
| **Bedrock Guardrails** | Configurable runtime content controls (filtering, PII protection, grounding checks) for foundation model applications |
| **Boosting** | Ensemble technique training models sequentially, each correcting prior errors, to reduce bias (e.g., XGBoost) |
| **Chunking** | Splitting source documents into retrievable pieces for a RAG vector store |
| **Confusion matrix** | A table of true/false positive/negative counts underlying classification metrics |
| **Data drift** | Statistical shift in production input data relative to training/reference data |
| **Data lake** | Schema-on-read storage (typically S3) holding structured, semi-structured, and unstructured data |
| **Data warehouse** | Schema-on-write storage (e.g., Redshift) optimized for structured BI queries |
| **Embedding** | A numeric vector representation of content capturing semantic meaning/similarity |
| **Ensemble learning** | Combining multiple models' predictions to improve overall performance |
| **ETL / ELT** | Extract-Transform-Load (transform before loading) vs. Extract-Load-Transform (transform after loading, typical of data lakes) |
| **Feature engineering** | Shaping raw data into model-ready inputs (imputation, encoding, scaling, binning, etc.) |
| **Fine-tuning** | Continuing to train a pretrained model on your own labeled data to adapt it to a specific task |
| **Foundation model (FM)** | A large, general-purpose pretrained model adaptable to many downstream tasks |
| **Guardrails vs. Evaluations** | Guardrails enforce policy at runtime; Evaluations measure quality/behavior offline or in testing |
| **Hyperparameter tuning** | Automatically searching combinations of model configuration settings to optimize performance |
| **IAM least privilege** | Granting only the minimum permissions required for a task |
| **Inference pipeline** | A linear sequence of containers (pre-processing, prediction, post-processing) executed together |
| **Knowledge Base (Bedrock)** | A managed RAG data source: ingestion, chunking, embedding, and vector storage in one pipeline |
| **LoRA (Low-Rank Adaptation)** | A parameter-efficient fine-tuning technique training small added matrices instead of all model weights |
| **MLOps** | Practices and tooling for reliably building, deploying, and operating ML systems in production |
| **Model distillation** | Training a smaller "student" model to approximate a larger "teacher" model's behavior |
| **Model parallelism** | Splitting a single model's layers/weights across multiple devices because it doesn't fit on one |
| **Overfitting** | A model that performs well on training data but poorly on unseen data |
| **Precision** | Of items flagged positive, the fraction that were actually positive |
| **Recall** | Of actual positives, the fraction correctly identified |
| **RAG (Retrieval-Augmented Generation)** | Injecting retrieved external information into a prompt at inference time |
| **Regularization** | Techniques (dropout, L1/L2, early stopping) that reduce overfitting |
| **Shadow testing** | Sending a copy of live traffic to a candidate model without affecting what users see |
| **SMOTE** | A technique generating synthetic minority-class samples to address class imbalance |
| **Temperature** | A generation parameter controlling the randomness of a language model's next-token choice |
| **Token** | The basic unit (word, sub-word, or character sequence) that a language model processes |
| **Transfer learning** | Adapting a model pretrained on one task/dataset to a new, related task with less data |
| **Vector database** | A data store optimized for similarity search over embedding vectors |

---

# Closing Notes

This guide mirrors the twelve content areas of the MLA-C02 course you're working through, cross-checked against AWS's official exam guide (Data Preparation 28%; ML/FM Development 24%; Deployment and Orchestration 24%; Operating, Monitoring, and Securing 24%). Because MLA-C02 is a significant refresh of the original MLA-C01 exam — folding in a full domain's worth of generative AI, Bedrock, and agent material that MLA-C01 never covered — if your course or any older third-party material still references "MLA-C01," treat the content here (and the official AWS exam guide linked above) as the authoritative, current version.

A natural next step before sitting the real exam: work through AWS's own official practice question set and Skill Builder exam-prep plan, and review this guide's Key Takeaways sections once more within 24 hours of your test date.

Good luck.
