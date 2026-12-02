# Advanced PySpark: End-to-End Retail ETL

**Participant practical guide | Day 4–5 | 6 hours**

Build a local retail data pipeline: CSV customers/products + nested JSON transactions + actual generated PNG files → Bronze → validated Silver → partitioned Gold → streaming analytics → dashboard. The images are synthetic product cards, not commercial photographs. No paid service, GPU or cloud account is needed.

**Architecture:** Raw files → Bronze Parquet → Silver clean records / quarantine / image metadata → Gold sales and product summaries → dashboard. A separate file-based Structured Streaming branch writes accepted events and finalized event-time windows to Parquet using independent checkpoints.

**Learning objectives:** schema enforcement, nested data, image bytes and metadata, data quality, columnar storage, compression, predicate pushdown, partition pruning, compaction, join tuning, AQE, streaming recovery, watermarks and late events. Use Spark UI throughout.

## Day 4 — Batch ETL and storage (180 minutes)

| Lab | Minutes |
|---|---:|
| 1. Setup and generate data | 25 |
| 2. Bronze ingestion | 25 |
| 3. Cleaning and quarantine | 25 |
| 4. Image metadata | 25 |
| 5. Format benchmark | 30 |
| 6. Gold pipeline and file organization | 50 |

## Lab 1 — Environment and source generation

### Fresh Windows setup (only once)

Install Docker Desktop and Git for Windows, then start Docker Desktop. Open PowerShell:

```powershell
New-Item -ItemType Directory -Force C:\PySpark-Training
cd C:\PySpark-Training
git clone https://github.com/Bharathtrainer/Advanced-PySpark-Training.git
docker run -d --name pyspark-training --hostname pyspark-training -p 127.0.0.1:8888:8888 -p 127.0.0.1:4040:4040 -p 127.0.0.1:4041:4041 --memory=6g --cpus=4 -v "C:\PySpark-Training:/home/jovyan/work" quay.io/jupyter/pyspark-notebook:latest
```

If the container already exists, skip docker run and use docker start. If the repository already exists, use git pull origin main inside it instead of cloning. Open Jupyter and navigate to work/Advanced-PySpark-Training/day-04. Run cells in order using Shift+Enter. Save the printed run directory for Day 5.

### Start an existing container

From Windows PowerShell:

```powershell
 docker start pyspark-training
 docker exec pyspark-training jupyter server list
 docker stats pyspark-training --no-stream
```

Open http://localhost:8888/lab using the token returned by Jupyter if prompted. Stop unused notebook kernels to release memory. Create a Python notebook under `work`. Run each Python block below in a separate cell, in order. If Pillow or matplotlib is missing, run `%pip install pillow matplotlib` in a notebook cell; restart the kernel if required before Lab 1. The existing container maps `C:\PySpark-Training` to `/home/jovyan/work`. Spark UI is normally http://localhost:4040 or 4041 if available; only previously published ports are reachable. Print `spark.sparkContext.uiWebUrl` to identify the active port.

```python
from pyspark.sql import SparkSession, functions as F, types as T
from pathlib import Path
from datetime import datetime, timezone
from PIL import Image, ImageDraw
import io, json, time, os, uuid

spark = (SparkSession.builder.appName('Retail-ETL-Capstone')
         .master('local[4]').config('spark.sql.shuffle.partitions','8')
         .config('spark.sql.adaptive.enabled','true').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
spark.conf.set('spark.sql.session.timeZone','UTC')
spark.conf.set('spark.sql.adaptive.enabled','true')
spark.conf.set('spark.sql.shuffle.partitions','8')
N = 1_000_000  # optional: 10_000_000 if resources permit
assert N % 100_000 == 0
ROOT = Path('/home/jovyan/work/Retail-ETL') / ('run-' + uuid.uuid4().hex[:8])
for name in ['raw/customers','raw/products','raw/transactions','raw/images','bronze','silver','gold','quarantine','benchmark','stream_input','stream_staging','checkpoints','stream_output']:
    (ROOT/name).mkdir(parents=True, exist_ok=True)
def p(name):
    return str(ROOT/name)
print('Run folder:', ROOT)
print('Spark:', spark.version, 'Master:', spark.sparkContext.master, 'UI:', spark.sparkContext.uiWebUrl)
```

If `raw/images` is missing, run `(ROOT/'raw/images').mkdir(parents=True, exist_ok=True)` before image generation. Keep the same ROOT for all labs; run setup only once per fresh run. Expect 99 PNG files (98 valid and one deliberately corrupt).

A new run directory prevents accidental overwriting of earlier labs. Record its name. Default workload is one million sales rather than ten million to limit disk usage and classroom runtime. For the larger workload allow several GB of free disk space; measure actual usage. Do not rerun the initialization cell mid-project unless starting a new run.

```python
spark.sparkContext.setJobGroup('L01','Generate source data')
customers = spark.range(100_000, numPartitions=4).select(
    F.col('id').alias('customer_id'),
    F.concat(F.lit('Customer_'), F.col('id')).alias('name'),
    F.when(F.col('id')%3==0,'Gold').when(F.col('id')%3==1,'Silver').otherwise('Bronze').alias('membership'))
products = spark.range(1000, numPartitions=4).select(
    F.col('id').alias('product_id'),
    F.concat(F.lit('Product_'), F.col('id')).alias('product_name'),
    F.element_at(F.array(*[F.lit(x) for x in ['Footwear','Electronics','Clothing','Accessories']]),
                 (F.col('id')%4+1).cast('int')).alias('category'))
transactions = spark.range(N, numPartitions=4).select(
    F.col('id').alias('transaction_id'), (F.col('id')%100000).alias('customer_id'),
    (F.col('id')%1000).alias('product_id'), ((F.col('id')%5000)+100).alias('amount'),
    F.element_at(F.array(*[F.lit(x) for x in ['South','North','East','West']]),
                 (F.col('id')%4+1).cast('int')).alias('region'),
    F.date_format(F.date_add(F.lit('2026-11-24').cast('date'),(F.col('id')%7).cast('int')),'yyyy-MM-dd').alias('transaction_date'),
    F.struct(F.when(F.col('id')%2==0,'UPI').otherwise('CARD').alias('method')).alias('payment'))
# Four invalid records, plus an exact duplicate of transaction 0.
bad = spark.createDataFrame([
    (N,0,0,None,'South','2026-11-24',('UPI',)),
    (N+1,999999,0,500,'North','2026-11-24',('CARD',)),
    (N+2,0,999999,-100,'East','2026-11-24',('UPI',)),
    (N+3,0,999999,500,'West','2026-11-24',('CARD',))
], transactions.schema)
raw_transactions = transactions.unionByName(bad).unionByName(transactions.filter('transaction_id = 0'))
customers.write.mode('overwrite').option('header',True).csv(p('raw/customers'))
products.write.mode('overwrite').option('header',True).csv(p('raw/products'))
raw_transactions.write.mode('overwrite').json(p('raw/transactions'))
# Generate real PNG bytes for 98 product cards, one corrupt file, one missing image.
(ROOT/'raw/images').mkdir(parents=True, exist_ok=True)
for i in range(98):
    im = Image.new('RGB',(320,240),((i*37)%160+60,(i*61)%160+60,(i*83)%160+60))
    d = ImageDraw.Draw(im)
    d.rectangle((20,20,300,220),outline='white',width=3)
    d.text((45,100),f'PRODUCT {i:03d}',fill='white')
    im.save(ROOT/'raw/images'/f'product_{i:03d}.png')
(ROOT/'raw/images'/'product_098.png').write_bytes(b'not a valid image')
print('Expected customers: 100000; products: 1000; raw transactions:',N+5)
print('Image files:',len(list((ROOT/'raw/images').glob('*.png'))))
assert len(list((ROOT/'raw/images').glob('*.png'))) == 99
```

Expected: 99 image files; 98 valid, 1 corrupt. Product 99 intentionally has no image; products 100–999 also lack images. The amounts are synthetic integer rupees; no real customer information is used.

## Lab 2 — Extract / Bronze ingestion

CSV is structured, JSON is semi-structured and images are binary unstructured data. Supply explicit schemas instead of relying on inference. Spark binaryFile represents one file per row; bytes are in `content`.

```python
spark.sparkContext.setJobGroup('L02','Bronze ingestion')
bronze_c = spark.read.schema(customers.schema).option('header',True).csv(p('raw/customers'))
bronze_p = spark.read.schema(products.schema).option('header',True).csv(p('raw/products'))
bronze_t = spark.read.schema(transactions.schema).json(p('raw/transactions'))
bronze_i = spark.read.format('binaryFile').option('pathGlobFilter','*.png').load(p('raw/images'))
for name,df in [('customers',bronze_c),('products',bronze_p),('transactions',bronze_t),('images',bronze_i)]:
    df.write.mode('overwrite').parquet(p('bronze/'+name))
bronze_t.printSchema()
bronze_t.show(5,truncate=False)
bronze_i.select('path','length','modificationTime').show(5,truncate=False)
assert bronze_t.count() == N+5
assert bronze_i.count() == 99
```

Expected nested `payment.method` and binary image `content`. In production, retain original objects in object storage and usually store image URIs plus metadata, not duplicate large binary payloads in a lake table. Bronze bytes are retained here for teaching.

## Lab 3 — Transform / Silver validation and quarantine

Normalize fields, flatten nested payment, identify invalid values and foreign keys, and remove exact duplicates. For conflicting rows with the same business key, production needs a deterministic business rule; this exercise only introduces an exact duplicate.

```python
spark.sparkContext.setJobGroup('L03','Silver validation')
c = spark.read.parquet(p('bronze/customers'))
products_s = spark.read.parquet(p('bronze/products'))
t = spark.read.parquet(p('bronze/transactions'))
normalized = (t.withColumn('region',F.initcap(F.trim('region')))
    .withColumn('payment_method',F.upper(F.trim(F.col('payment.method'))))
    .drop('payment').withColumn('transaction_date',F.to_date('transaction_date')))
c_keys = c.select('customer_id').withColumn('customer_exists',F.lit(True))
p_keys = products_s.select('product_id').withColumn('product_exists',F.lit(True))
checked = (normalized.join(F.broadcast(c_keys),'customer_id','left')
    .join(F.broadcast(p_keys),'product_id','left')
    .withColumn('error_reason',F.when(F.col('transaction_id').isNull(),'MISSING_ID')
        .when(F.col('amount').isNull() | (F.col('amount')<=0),'INVALID_AMOUNT')
        .when(F.col('customer_exists').isNull(),'UNKNOWN_CUSTOMER')
        .when(F.col('product_exists').isNull(),'UNKNOWN_PRODUCT')
        .when(F.col('transaction_date').isNull(),'INVALID_DATE')
        .when(F.col('region').isNull() | ~F.col('region').isin('South','North','East','West'),'INVALID_REGION')))
invalid = checked.filter(F.col('error_reason').isNotNull()).drop('customer_exists','product_exists')
valid = checked.filter(F.col('error_reason').isNull()).drop('error_reason','customer_exists','product_exists')
clean = valid.dropDuplicates()
invalid.write.mode('overwrite').parquet(p('quarantine/transactions'))
clean.write.mode('overwrite').parquet(p('silver/transactions'))
c.write.mode('overwrite').parquet(p('silver/customers'))
products_s.write.mode('overwrite').parquet(p('silver/products'))
print('Invalid:',invalid.count(),'Exact duplicates removed:',valid.count()-clean.count())
invalid.select('transaction_id','error_reason').show()
assert invalid.count()==4
assert set(r.error_reason for r in invalid.select('error_reason').distinct().collect()) == {'INVALID_AMOUNT','UNKNOWN_CUSTOMER','UNKNOWN_PRODUCT'}
assert valid.count()-clean.count()==1
assert clean.count()==N
assert clean.select('transaction_id').distinct().count()==N
```

Expected: four invalid rows, one duplicate removed, N valid rows. The negative-amount row has two problems; the first matching rule is recorded. The fourth invalid row independently tests UNKNOWN_PRODUCT. For multi-error reporting, use an array of violations. Validate that broadcast tables fit memory in real deployments.

## Lab 4 — Process images and integrate metadata

A Python UDF decodes binary content using Pillow on Spark workers. Invalid images return a quality status rather than crashing the entire job. The example limits decoded dimensions before fully loading image pixels. For untrusted production input use resource isolation, byte limits and hardened decoding.

```python
spark.sparkContext.setJobGroup('L04','Image quality ETL')
image_schema = T.StructType([
    T.StructField('width',T.IntegerType()), T.StructField('height',T.IntegerType()),
    T.StructField('image_format',T.StringType()), T.StructField('color_mode',T.StringType()),
    T.StructField('status',T.StringType())])
@F.udf(image_schema)
def inspect_image(content):
    try:
        from PIL import Image
        import io
        if content is None or len(content)>20*1024*1024:
            return (None,None,None,None,'INVALID_SIZE')
        with Image.open(io.BytesIO(content)) as im:
            w,h=im.size
            if w*h>20_000_000:
                return (None,None,None,None,'TOO_LARGE')
            fmt,mode=im.format,im.mode
            im.load()
            return (w,h,fmt,mode,'VALID')
    except Exception:
        return (None,None,None,None,'CORRUPT')
images = spark.read.parquet(p('bronze/images'))
metadata = (images.withColumn('product_id',F.regexp_extract('path',r'product_(\d+)\.png$',1).cast('long'))
    .withColumn('meta',inspect_image('content'))
    .select('product_id','path','length','meta.*'))
metadata.write.mode('overwrite').parquet(p('silver/image_metadata'))
metadata = spark.read.parquet(p('silver/image_metadata'))
metadata.filter(F.col('status')!='VALID').write.mode('overwrite').parquet(p('quarantine/images'))
metadata.groupBy('status').count().show()
assert metadata.filter("status='VALID'").count()==98
assert metadata.filter("status='CORRUPT'").count()==1
product_images = (products_s.join(metadata,'product_id','left')
    .withColumn('status',F.coalesce('status',F.lit('MISSING'))))
product_images.groupBy('status').count().show()
assert product_images.filter("status='MISSING'").count()==901
product_images.write.mode('overwrite').parquet(p('silver/products_with_images'))
```

Expected 98 valid, 1 corrupt, 901 missing. Valid images are 320×240 RGB PNG. This extracts metadata, not semantic image recognition. AI embeddings or classification could be added later with a model and suitable resources.

## Lab 5 — Storage format benchmarking

Compare the same projected dataset stored as CSV, JSON, Parquet and ORC. Measure write wall time, read-plus-aggregation wall time, and physical data file sizes. CSV/JSON use uncompressed text; Parquet/ORC use Snappy, so differences combine layout and compression. Run separate compression comparison afterward.

```python
spark.sparkContext.setJobGroup('L05','File formats benchmark')
base = spark.read.parquet(p('silver/transactions')).select('transaction_id','customer_id','product_id','amount','region','transaction_date')
expected = N//5000 * sum(range(3001,5100))
expected_filtered = N//5000 * 2099
results=[]
def size_mib(folder):
    return sum(f.stat().st_size for f in Path(folder).rglob('part-*') if f.is_file())/2**20
for fmt in ['csv','json','parquet','orc']:
    dest=p('benchmark/'+fmt)
    spark.sparkContext.setJobGroup('FORMAT-'+fmt,'Format benchmark '+fmt)
    writer=base.coalesce(4).write.mode('overwrite').format(fmt)
    if fmt=='csv': writer=writer.option('header',True)
    if fmt in ('parquet','orc'): writer=writer.option('compression','snappy')
    start=time.perf_counter(); writer.save(dest); wt=time.perf_counter()-start
    reader=spark.read.format(fmt)
    if fmt in ('csv','json'): reader=reader.schema(base.schema)
    if fmt=='csv': reader=reader.option('header',True)
    start=time.perf_counter()
    q=reader.load(dest).filter(F.col('amount')>3000).agg(F.count('*').alias('n'),F.sum('amount').alias('revenue'))
    row=q.collect()[0]; rt=time.perf_counter()-start
    assert row.n==expected_filtered and row.revenue==expected
    results.append((fmt,round(size_mib(dest),2),round(wt,3),round(rt,3)))
    q.explain('formatted')
spark.createDataFrame(results,['format','size_MiB','write_seconds','query_seconds']).show()
```

Expected: all formats produce the same count and revenue; for N=1M, count=419800 and revenue=1700190000. Actual times and sizes depend on laptop, compression, OS cache and JVM warm-up. Record results; repeat queries at least three times and compare medians for more credible measurements. In formatted plans inspect `ReadSchema` (column pruning) and `PushedFilters` (predicate pushdown). A pushed filter does not imply every row or row group was skipped.

```python
for codec in ['uncompressed','snappy','gzip']:
    dest=p('benchmark/parquet-'+codec)
    start=time.perf_counter()
    base.coalesce(4).write.mode('overwrite').option('compression',codec).parquet(dest)
    print(codec,'MiB:',round(size_mib(dest),2),'write seconds:',round(time.perf_counter()-start,3))
```

## Lab 6 — Gold ETL, partition pruning and compaction

Join clean sales with the customer and product dimensions. Do not join binary image content into the large transaction fact table. Join image metadata only to aggregated product reports. Keep the same business totals as Day 3.

```python
spark.sparkContext.setJobGroup('L06','Gold ETL')
clean = spark.read.parquet(p('silver/transactions'))
customer_dim=spark.read.parquet(p('silver/customers')).select('customer_id','membership')
product_dim=spark.read.parquet(p('silver/products'))
fact=(clean.join(F.broadcast(customer_dim),'customer_id','inner')
      .join(F.broadcast(product_dim),'product_id','inner'))
fact.write.mode('overwrite').partitionBy('transaction_date','region').parquet(p('gold/sales_fact'))
loaded=spark.read.parquet(p('gold/sales_fact'))
regional=loaded.groupBy('region').agg(F.count('*').alias('transactions'),F.sum('amount').alias('revenue'))
regional.write.mode('overwrite').parquet(p('gold/region_summary'))
product_sales=loaded.groupBy('product_id').agg(F.count('*').alias('transactions'),F.sum('amount').alias('revenue'))
product_report=product_sales.join(spark.read.parquet(p('silver/products_with_images')),'product_id','left')
product_report.write.mode('overwrite').parquet(p('gold/product_summary'))
loaded.groupBy('membership').agg(F.sum('amount').alias('revenue')).show()
regional.orderBy('region').show()
validation=loaded.agg(F.count('*').alias('n'),F.sum('amount').alias('revenue')).first()
assert validation.n==N and validation.revenue==N//5000*sum(range(100,5100))
assert product_report.count()==1000
print('Batch validation PASSED',validation)
```

For N=1M: 1,000,000 rows; total revenue 2,599,500,000; each region has 250,000 sales. The 10M variant has revenue 25,995,000,000.

```python
subset=loaded.filter((F.col('transaction_date')=='2026-11-24') & (F.col('region')=='South'))
subset.agg(F.count('*'),F.sum('amount')).show()
subset.explain('formatted')
print('Physical partition directories:',len(list((ROOT/'gold/sales_fact').glob('transaction_date=*/region=*'))))
```

Inspect `PartitionFilters` in Spark UI or the formatted plan. There should be 28 date/region combinations. File partitioning is an on-disk layout; Spark execution partitions are a different concept. Compact an illustrative single selected partition into a separate location; do not overwrite a path currently being read.

```python
before=len(list((ROOT/'gold/sales_fact/transaction_date=2026-11-24/region=South').glob('part-*')))
subset.coalesce(1).write.mode('overwrite').parquet(p('gold/compacted_demo'))
after=len(list((ROOT/'gold/compacted_demo').glob('part-*')))
assert spark.read.parquet(p('gold/compacted_demo')).count()==subset.count()
print('Selected partition files before:',before,'after:',after)
assert subset.agg(F.sum('amount')).first() == spark.read.parquet(p('gold/compacted_demo')).agg(F.sum('amount')).first()
for key in ['spark.jobGroup.id', 'spark.job.description', 'spark.job.interruptOnCancel']:
    spark.sparkContext.setLocalProperty(key, None)
print('Job group cleared successfully')
```

Coalesce(1) is only for this small teaching subset; never force huge production partitions into one file. Aim for appropriate file sizes based on measured workloads. Compare Spark UI Jobs, Stages, SQL and input/shuffle metrics.

**Day 4 checkpoint:** raw + Bronze + Silver + quarantine + Gold created, four formats validated, partition pruning demonstrated. Preserve the notebook kernel or record ROOT for Day 5. If restarting, recreate Spark session/imports, set ROOT to the existing run path and define p(name) again; do not rerun data generation.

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

### Optional standalone Streamlit dashboard — Windows + Docker

Use the existing [capstone dashboard](../capstone/dashboard.py); do not paste Streamlit application code into a notebook cell. Complete Day 4 Gold outputs and Day 5 Lab 10 for streaming charts. Each participant must use their own run directory.

#### Recommended: independent dashboard container (Windows PowerShell)

Keep the existing Spark container and streaming queries running. From Windows PowerShell:

```powershell
cd C:\PySpark-Training\Advanced-PySpark-Training
git pull origin main
docker run -d --name retail-dashboard -p 127.0.0.1:8501:8501 -v "C:\PySpark-Training:/home/jovyan/work:ro" python:3.12-slim sh -c "pip install streamlit pandas pyarrow pillow && streamlit run /home/jovyan/work/Advanced-PySpark-Training/capstone/dashboard.py --server.address 0.0.0.0 --server.port 8501"
docker logs -f retail-dashboard
```

Wait for the server startup message. Press Ctrl+C to exit log following (the container keeps running). Open http://localhost:8501 and enter your actual Linux run directory, e.g. `/home/jovyan/work/Retail-ETL/run-03914b51` (trainer example only). Click Refresh data to reload results. Internet access is needed for the image and dependencies. The read-only mount protects the ETL data. If the container already exists, use `docker start retail-dashboard` rather than creating another. If port 8501 is occupied, choose another host port such as 8502 in the mapping and browser URL.

```powershell
docker ps --filter name=retail-dashboard
curl.exe http://localhost:8501/_stcore/health
```

Expected health response: `ok`. To stop only the dashboard: `docker stop retail-dashboard`.

#### Alternative: existing PySpark container (Jupyter Terminal)

If Streamlit is missing, run `%pip install streamlit pandas pyarrow pillow` in a notebook cell, or `python -m pip install streamlit pandas pyarrow pillow` in Jupyter Terminal. Locate the actual file:

```bash
find /home/jovyan/work -name dashboard.py
cd /home/jovyan/work/Advanced-PySpark-Training
ls -l capstone/dashboard.py
```

If both day-04/dashboard.py and capstone/dashboard.py exist, compare with `diff -u day-04/dashboard.py capstone/dashboard.py`. Prefer the capstone version. The Day 4 copy may be a locally created file.

One-line launch:

```bash
streamlit run /home/jovyan/work/Advanced-PySpark-Training/capstone/dashboard.py --server.address 0.0.0.0 --server.port 8501
```

Equivalent multiline launch (backslash must be the final character, with no trailing spaces):

```bash
streamlit run /home/jovyan/work/Advanced-PySpark-Training/capstone/dashboard.py \
    --server.address 0.0.0.0 \
    --server.port 8501
```

For a locally created Day 4 copy, substitute `/home/jovyan/work/Advanced-PySpark-Training/day-04/dashboard.py`. In another terminal run `curl http://localhost:8501/_stcore/health`. The trainer observed successful Uvicorn startup on port 8501. WSL poll-based watching is informational.

The original training container publishes 8888, 4040 and 4041, not 8501. A healthy internal server does not imply Windows browser access. Optional proxy experiment:

```bash
pip install jupyter-server-proxy
jupyter server extension list
```

Try http://localhost:8888/proxy/8501/ only if the running Jupyter server has loaded the extension. The trainer received 404 after installing it; a restart may be needed, and proxy compatibility is not guaranteed. Do not restart Jupyter while streaming work is active. Use the independent container above instead.

#### Alternative: native Windows Python

From the repository directory in PowerShell:

```powershell
python -m pip install -r capstone/requirements-dashboard.txt
python -m streamlit run capstone/dashboard.py
```

Open http://localhost:8501. Use the Windows path, e.g. `C:\PySpark-Training\Retail-ETL\run-03914b51`. No Docker port change is required.

#### Troubleshooting and validation

| Symptom | Fix |
|---|---|
| ModuleNotFoundError: streamlit | Install dependencies in the environment launching the app. |
| missing ScriptRunContext / session state warning | Launch with streamlit run in a terminal, not as notebook Python code. |
| File does not exist: dashboard.py | Use find and the actual repository path. |
| Invalid command with backslashes | Use one line without backslashes or proper newline continuation. |
| FileNotFoundError for run-REPLACE or C:/home/jovyan/... | Use the actual run folder for the OS: Linux /home/jovyan/work/... or Windows C:\\PySpark-Training\\...; never mix them. |
| Proxy 404 / browser cannot connect | Use the separate dashboard container with published port. |

For the default one-million-row dataset expect 1,000,000 transactions, ₹259.95 crore revenue, 1,000 products, four regional bars, 98 valid / 1 corrupt / 901 missing images, three top valid product images and three finalized windows totaling ₹1,500 after Lab 10. Submit a screenshot. The dashboard reads aggregated Parquet with Pandas, not a new Spark session. Refresh is manual. The independent-container browser workflow is recommended but has not yet been confirmed by the trainer; internal Streamlit startup was confirmed.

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