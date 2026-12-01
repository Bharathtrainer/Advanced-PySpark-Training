# Day 5
Run Day 4 first. Use the exact run directory, with fresh streaming paths. The day-wise notebook includes restart initialization.

## Step 0 — Reconnect to Day 4 (new notebook/kernel)

```python
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T
spark=SparkSession.builder.appName("Retail-Streaming").master("local[4]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
base_dir=Path("/home/jovyan/work/Retail-ETL")
ready=sorted(x for x in base_dir.glob("run-*") if (x/"gold/sales_fact").exists())
print("Completed Day 4 runs:", *ready, sep="\n")
ROOT=Path(input("Enter the exact Day 4 run directory: ").strip())
assert (ROOT/"gold/sales_fact").exists(), "Complete Day 4 or select its correct run directory"
def p(path): return str(ROOT/path)
N=spark.read.parquet(p("silver/transactions")).count()
for folder in ["stream_input","stream_staging","stream_output","checkpoints"]:
    (ROOT/folder).mkdir(parents=True, exist_ok=True)
print("ETL root:", ROOT, "Clean transactions:", N)
```

## Day 5 — Structured Streaming and dashboard (180 minutes)

| Lab | Minutes |
|---|---:|
| 7. File streaming ingestion | 30 |
| 8. Checkpoint recovery | 30 |
| 9. Event time/windows | 30 |
| 10. Watermarks and late data | 30 |
| 11. Dashboard | 40 |
| 12. Validation and operational discussion | 20 |

## Lab 7 — Streaming ingestion

A file source simulates arriving events; no Kafka broker is required. Each JSON file is atomically moved into the watched directory, never edited in place. This is a micro-batch demonstration, not a Kafka deployment. Run only once per fresh streaming directory/checkpoint pair. If repeating the entire streaming scenario, use a fresh run directory for streaming paths.

```python
from pathlib import Path
import os,json
from pyspark.sql import functions as F, types as T
spark.conf.set('spark.sql.session.timeZone','UTC')
spark.conf.set('spark.sql.shuffle.partitions','4')
stream_schema=T.StructType([
    T.StructField('event_id',T.StringType()),T.StructField('event_time',T.TimestampType()),
    T.StructField('region',T.StringType()),T.StructField('amount',T.LongType())])
stream=(spark.readStream.schema(stream_schema).option('maxFilesPerTrigger',1).json(p('stream_input')))
accepted=stream.filter(F.col('event_id').isNotNull() & F.col('event_time').isNotNull() & (F.col('amount')>0))
def start_ingest():
    return (accepted.writeStream.format('parquet').outputMode('append')
            .option('path',p('stream_output/events'))
            .option('checkpointLocation',p('checkpoints/events'))
            .queryName('retail_events').start())
def publish(name, rows):
    tmp=ROOT/'stream_staging'/name
    final=ROOT/'stream_input'/name
    if final.exists(): raise FileExistsError(final)
    with tmp.open('w',encoding='utf-8') as f:
        for event_id,ts,region,amount in rows:
            f.write(json.dumps(dict(event_id=event_id,event_time=ts,region=region,amount=amount))+'\n')
    os.replace(tmp,final)
q_events=start_ingest()
publish('batch01.json',[
    ('e1','2026-11-30T10:00:10Z','South',100),
    ('e2','2026-11-30T10:00:20Z','South',200),
    ('e3','2026-11-30T10:01:10Z','South',300)])
q_events.processAllAvailable()
spark.read.parquet(p('stream_output/events')).show()
assert spark.read.parquet(p('stream_output/events')).count()==3
```

## Lab 8 — Checkpoint recovery

Stop only the ingestion query, publish a file while it is offline, then restart with the same source, sink and checkpoint. The old file should not be ingested again. Do not delete checkpoint data. A checkpoint records progress, commits and query state; it is not a substitute for a backup. Exactly-once claims depend on source and sink semantics; this lab uses the recoverable file source and file sink, not arbitrary external side effects.

```python
q_events.stop()
publish('batch02.json',[('e4','2026-11-30T10:04:30Z','South',400)])
q_events=start_ingest()
q_events.processAllAvailable()
events=spark.read.parquet(p('stream_output/events'))
assert events.count()==4 and events.select('event_id').distinct().count()==4
print('Checkpoint recovery PASSED')
print('Checkpoint entries:',[x.name for x in (ROOT/'checkpoints/events').iterdir()])
```

## Lab 9 — Event time and window aggregation

Event time is when the sale occurred; processing time is when Spark processed it. Use one-minute event-time windows and a two-minute watermark. Append mode writes finalized windows only after the watermark passes their end. This independent query starts with a new checkpoint and reads existing files as well as new ones. To guarantee the first two input files are processed in the intended order for the watermark lab, they were published sequentially; file source normally orders by modification time (the batches have distinct arrival times in this exercise).

```python
windows=(accepted.withWatermark('event_time','2 minutes')
         .groupBy(F.window('event_time','1 minute'),'region')
         .agg(F.sum('amount').alias('revenue'),F.count('*').alias('transactions'))
         .select(F.col('window.start').alias('window_start'),F.col('window.end').alias('window_end'),'region','revenue','transactions'))
q_windows=(windows.writeStream.format('parquet').outputMode('append')
           .option('path',p('stream_output/windows'))
           .option('checkpointLocation',p('checkpoints/windows'))
           .queryName('retail_windows').start())
q_windows.processAllAvailable()
print(q_windows.lastProgress)
```

Expected watermark near 10:02:30 after batch02 and a subsequent state-cleanup batch. Streaming uses separate checkpoints per query. AQE behavior in batch should not be assumed to apply to stateful streaming queries; shuffle partition settings for a stateful query should remain stable across restarts.

## Lab 10 — Late-arriving events and watermark validation

Wait for the first two files to be processed with the call above before publishing late data. An event at 10:00:30 is older than the watermark and belongs to an already finalized window; an event at 10:04:40 remains acceptable. Advance event time again to close the 10:04 window. The raw ingestion branch intentionally preserves the late event for auditing and possible reconciliation.

```python
publish('batch03.json',[
    ('e5','2026-11-30T10:00:30Z','South',999),
    ('e6','2026-11-30T10:04:40Z','South',500)])
q_events.processAllAvailable(); q_windows.processAllAvailable()
publish('batch04.json',[('e7','2026-11-30T10:08:00Z','South',600)])
q_events.processAllAvailable(); q_windows.processAllAvailable()
events=spark.read.parquet(p('stream_output/events'))
final_windows=spark.read.parquet(p('stream_output/windows'))
final_windows.orderBy('window_start').show(truncate=False)
print('Raw events:',events.count())
for progress in q_windows.recentProgress:
    print('Batch:',progress.get('batchId'),'watermark:',progress.get('eventTime',{}).get('watermark'),
          'dropped:',sum(x.get('numRowsDroppedByWatermark',0) for x in progress.get('stateOperators',[])))
assert events.count()==7
assert events.agg(F.sum('amount')).first()[0]==3099
rows=final_windows.select(F.date_format('window_start','HH:mm').alias('minute'),'revenue','transactions').collect()
actual={r.minute:(r.revenue,r.transactions) for r in rows}
assert actual=={'10:00':(300,2),'10:01':(300,1),'10:04':(900,2)},actual
print('Watermark validation PASSED')
```

Expected finalized windows (UTC): 10:00 = 300 / 2 events; 10:01 = 300 / 1; 10:04 = 900 / 2. The 999 event remains in raw events but not finalized aggregates. The 10:08 window is still open. If the last window has not appeared, inspect `lastProgress`, exceptions and watermark; a later event-time batch may be required if no-data micro-batches are disabled. Do not substitute processing-time sleeps for advancing event time. Watermarks are a threshold for state management, not a guarantee that every event older than a threshold is always dropped in every query type.

## Lab 11 — Business dashboard with image gallery

Run this notebook dashboard from Jupyter. Only aggregated records are collected to the driver. The image files are actual local files generated in Lab 1, and only valid images are shown. The streaming chart is a snapshot; rerun the cell after new micro-batches. No extra web server is needed.

```python
import matplotlib.pyplot as plt
from IPython.display import display, Markdown
from PIL import Image
region_rows=spark.read.parquet(p('gold/region_summary')).orderBy('region').collect()
product_rows=(spark.read.parquet(p('gold/product_summary')).filter("status='VALID'")
              .orderBy(F.desc('revenue'),'product_id').limit(6).collect())
window_rows=spark.read.parquet(p('stream_output/windows')).orderBy('window_start').collect()
revenue=sum(r.revenue for r in region_rows)
count=sum(r.transactions for r in region_rows)
display(Markdown(f'## Retail Intelligence Dashboard\n**Transactions:** {count:,} | **Revenue:** ₹{revenue:,} | **Customers:** 100,000 | **Products:** 1,000'))
plt.figure(figsize=(8,3)); plt.bar([r.region for r in region_rows],[r.revenue/1e7 for r in region_rows]); plt.ylabel('Revenue (₹ crore)'); plt.title('Regional sales'); plt.tight_layout(); plt.show()
plt.figure(figsize=(12,5))
for i,r in enumerate(product_rows,1):
    plt.subplot(2,3,i)
    with Image.open(ROOT/'raw/images'/f'product_{r.product_id:03d}.png') as im: plt.imshow(im.copy())
    plt.title(f'{r.product_name}\n₹{r.revenue:,}'); plt.axis('off')
plt.tight_layout(); plt.show()
plt.figure(figsize=(8,3)); plt.bar([r.window_start.strftime('%H:%M') for r in window_rows],[r.revenue for r in window_rows]); plt.title('Finalized streaming windows (UTC)'); plt.ylabel('Revenue (₹)'); plt.tight_layout(); plt.show()
```

### Optional standalone Streamlit dashboard (Windows)

Install in a Windows Python environment using PowerShell: `python -m pip install streamlit pandas pyarrow pillow`. Create `dashboard.py` on Windows with the following code (not inside a notebook). Select the exact run folder printed in Lab 1. Streamlit uses Gold outputs directly, not a new Spark session. Click refresh to reload the latest finalized streaming data.

```python
# dashboard.py
import streamlit as st
import pandas as pd
from pathlib import Path
st.set_page_config(page_title='Retail ETL',layout='wide')
st.title('Retail Intelligence Dashboard')
root=Path(st.text_input('Run directory',r'C:\PySpark-Training\Retail-ETL\run-REPLACE'))
st.button('Refresh data')
if not (root/'gold/region_summary').exists():
    st.info('Enter the actual run directory generated in Lab 1.'); st.stop()
regions=pd.read_parquet(root/'gold/region_summary')
products=pd.read_parquet(root/'gold/product_summary')
a,b,c=st.columns(3)
a.metric('Transactions',f"{regions.transactions.sum():,}")
b.metric('Revenue',f"₹{regions.revenue.sum():,}")
c.metric('Products',f"{len(products):,}")
st.bar_chart(regions.set_index('region')['revenue'])
st.subheader('Image quality')
st.dataframe(products['status'].value_counts().rename('products'))
st.subheader('Top products with valid images')
for col,(_,r) in zip(st.columns(3),products[products.status=='VALID'].nlargest(3,'revenue').iterrows()):
    col.image(str(root/'raw/images'/f'product_{int(r.product_id):03d}.png'))
    col.write(f"{r.product_name} — ₹{r.revenue:,}")
st.subheader('Finalized streaming windows')
window_path=root/'stream_output/windows'
if window_path.exists():
    try:
        w=pd.read_parquet(window_path)
        if not w.empty:
            st.dataframe(w.sort_values('window_start'))
            st.bar_chart(w.groupby('window_start')['revenue'].sum())
    except (OSError,ValueError) as exc:
        st.warning(f'Windows not yet readable: {exc}')
```

Launch: `python -m streamlit run dashboard.py` then open http://localhost:8501. Because this server runs on Windows, no additional Docker port mapping is needed. Streamlit is optional; the notebook dashboard is the required classroom deliverable.

## Lab 12 — Final acceptance and shutdown

```python
assert spark.read.parquet(p('silver/transactions')).count()==N
assert spark.read.parquet(p('quarantine/transactions')).count() in (3,4)  # legacy Day 4 runs: 3; updated runs: 4
assert spark.read.parquet(p('quarantine/images')).count()==1
assert spark.read.parquet(p('gold/sales_fact')).agg(F.sum('amount')).first()[0]==N//5000*sum(range(100,5100))
assert spark.read.parquet(p('stream_output/events')).count()==7
assert spark.read.parquet(p('stream_output/windows')).agg(F.sum('revenue')).first()[0]==1500
print('END-TO-END VALIDATION PASSED')
q_events.stop(); q_windows.stop()
for key in ['spark.jobGroup.id', 'spark.job.description', 'spark.job.interruptOnCancel']:
    spark.sparkContext.setLocalProperty(key, None)
print('Job group cleared successfully')
```

If the kernel was restarted after Day 4, set `N` to the original workload size before final validation. Stop streaming queries before shutting down the container; keep checkpoints for recovery. Do not delete data from the shared mounted directory unless you know which run you are removing.

### Participant submission checklist

- Notebook with executed outputs; run directory name; Spark version and hardware allocation.
- Raw/Bronze/Silver/Gold counts, duplicate and quarantine evidence, image metadata and gallery.
- CSV/JSON/Parquet/ORC sizes and elapsed times; Parquet compression comparison.
- Spark UI SQL plan screenshots showing pushed filters, partition filters and broadcast joins.
- Checkpoint recovery count, watermark progress, and finalized window output.
- Dashboard screenshot and final validation message.

### Assessment (100 marks)

| Area | Marks |
|---|---:|
| Source generation and Bronze ingestion | 10 |
| Silver validation and quarantine | 15 |
| Image processing | 15 |
| Storage benchmarking and pruning | 20 |
| Gold integration and correctness | 15 |
| Streaming recovery and watermark | 15 |
| Dashboard and explanation | 10 |

### Production discussion

Replace local directories with object storage; Kafka or managed event ingestion for live events; a transactional table format (Delta Lake/Iceberg/Hudi) where appropriate; orchestrate via Airflow or equivalent; use distributed executors, RBAC, encryption, data contracts, observability, idempotent writes and recovery testing. Add event-ID deduplication with a defined retention policy if upstream events may repeat. The classroom file sink does not implement business-key upserts. For late events, retain raw data and implement a reconciliation/backfill process. For images, keep original objects in storage and store metadata, hashes and optional embeddings in tables. Benchmark with real data, realistic concurrency, repeated runs and full I/O. Do not interpret local synthetic benchmark speed as a production SLA.

**Verification status:** This guide is authored for the existing local Spark setup. Expected values are derived from deterministic data generation; Spark and Streamlit execution were not verified in the authoring environment. Run the labs sequentially and inspect actual outputs before classroom delivery.