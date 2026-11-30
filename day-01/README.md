# Spark execution fundamentals

Reconstructed classroom labs. Run sequentially in Jupyter; inspect Spark UI and record actual results.

## Initialize Spark

```python
from pyspark.sql import SparkSession, functions as F, types as T
import time
spark=SparkSession.builder.appName("Advanced-PySpark").master("local[4]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions","4")
spark.conf.set("spark.sql.adaptive.enabled","false")
print(spark.version,spark.sparkContext.uiWebUrl)
```

## Narrow transformations — expected 10 even IDs, four partitions. local[4] is four threads, not four workers.

```python
df=spark.range(0,20,1,4)
spark.sparkContext.setJobGroup("DAY1-FILTER","Narrow filter")
filtered=df.filter("id % 2 = 0")
print(filtered.collect())
print(df.rdd.getNumPartitions())
filtered.explain()
```

## Wide transformations — inspect Exchange, Jobs and Stages. Expected five buckets of 10000.

```python
spark.sparkContext.setJobGroup("DAY1-GROUP","Shuffle aggregation")
result=spark.range(0,100000,1,4).filter("id % 2 = 0").groupBy((F.col("id")%10).alias("bucket")).count()
result.show()
result.explain()
```

## Employee analytics — IT 180000, HR 135000, Finance 120000.

```python
employees=[(1,"Ravi","IT",50000),(2,"Priya","HR",40000),(3,"Kiran","IT",60000),(4,"Anita","Finance",55000),(5,"Rahul","HR",45000),(6,"Sneha","IT",70000),(7,"Arjun","Finance",65000),(8,"Divya","HR",50000)]
employee_df=spark.createDataFrame(spark.sparkContext.parallelize(employees,4),["id","name","department","salary"])
employee_df.show()
employee_df.groupBy("department").agg(F.sum("salary").alias("total_salary")).show()
assert employee_df.agg(F.sum("salary")).first()[0]==435000
spark.sparkContext.clearJobGroup()
```

## Notebook dashboard — collect aggregated data only.

```python
import matplotlib.pyplot as plt
summary=employee_df.groupBy("department").agg(F.sum("salary").alias("payroll")).orderBy("department").collect()
plt.bar([r.department for r in summary],[r.payroll for r in summary])
plt.ylabel("Payroll")
plt.title("Employee payroll by department")
plt.show()
```
