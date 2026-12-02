# Advanced PySpark Training | 5-day practical workshop

Day-wise training notes, notebooks, benchmark challenge and end-to-end retail ETL capstone. Days 1–3 reconstruct classroom material from available notes and code; Days 4–5 are planned labs, not execution-verified. Original workshop notebook retained separately.

| Day | Topic | Start here |
|---|---|---|
| 1 | Jobs, stages, tasks, Spark UI | [Notebook](day-01/Day01_Advanced_PySpark.ipynb) · [Notes](day-01/README.md) |
| 2 | Arrays, structs, maps, JSON, data quality | [Notebook](day-02/Day02_Advanced_PySpark.ipynb) · [Notes](day-02/README.md) |
| 3 | Catalyst, joins, cache, skew, AQE, benchmarks | [Notebook](day-03/Day03_Advanced_PySpark.ipynb) · [Challenge](day-03/challenge/Participant_Benchmark.ipynb) · [Results](day-03/benchmark-results.md) |
| 4 | Batch ETL, images, storage and file partitioning | [Notebook](day-04/Day04_Advanced_PySpark.ipynb) |
| 5 | Streaming, recovery, watermarks and dashboard | [Notebook](day-05/Day05_Advanced_PySpark.ipynb) |

## Setup (Windows PowerShell)

Download the [latest ZIP](https://github.com/Bharathtrainer/Advanced-PySpark-Training/archive/refs/heads/main.zip) or clone the repository into C:\PySpark-Training. For existing clones run `git pull origin main`. For ETL, start with [Day 4 instructions](day-04/README.md), then [Day 5 instructions](day-05/README.md).
Start Docker Desktop. If the training container already exists, use `docker start pyspark-training`. For a new container only:

```powershell
New-Item -ItemType Directory -Force C:\PySpark-Training
docker run -d --name pyspark-training --hostname pyspark-training -p 127.0.0.1:8888:8888 -p 127.0.0.1:4040:4040 -p 127.0.0.1:4041:4041 --memory=6g --cpus=4 -v "C:\PySpark-Training:/home/jovyan/work" quay.io/jupyter/pyspark-notebook:latest
docker exec pyspark-training jupyter server list
```
Place this repository inside `C:\PySpark-Training`. Open http://localhost:8888/lab and use the printed token if required. Run notebooks in order, preferably one active kernel. Spark UI port normally 4040 or 4041. Install Pillow and matplotlib in notebook if missing (`%pip install pillow matplotlib`). Use local[4] for repeatability. The image tag is mutable; record actual image digest and Spark version for controlled tests.

## Capstone
[Complete guide](capstone/End_to_End_ETL_Guide.md) · [Single notebook](capstone/Retail_End_to_End_ETL.ipynb) · [Streamlit dashboard](capstone/dashboard.py). Use either single notebook or day-wise Day 4 and 5, not both in the same run. Synthetic images and datasets generated locally. Default one million transactions; optional ten million. Day 5 requires exact Day 4 run directory. Dashboard: follow the [standalone dashboard launch and troubleshooting steps](day-05/README.md#optional-standalone-streamlit-dashboard--windows--docker), including a separate Docker container that preserves the active Spark session.

## Verification
Notebook syntax and structure checked during packaging; full Spark/Streamlit execution not tested here. Actual participant benchmark results are anonymized. The original client syllabus and raw pasted participant logs are not included; reconstructed notes are not verbatim session transcripts. No license is assigned without owner approval.

## Extra exercises
[Employee dashboard](reference/Employee_Dashboard/README.txt). [Day 3 benchmark challenge](day-03/challenge/Participant_Benchmark.ipynb). The GitHub version reconstructs day-wise material from classroom source and the ETL guide; it is not a byte-identical copy of the earlier ZIP. Full execution remains unverified.
