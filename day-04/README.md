# Advanced PySpark: End-to-End Retail ETL

**Participant practical guide | Day 4 | 3 hours**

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



Continue with [Day 5 streaming guide](../day-05/README.md).
