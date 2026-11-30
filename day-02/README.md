# Nested data and data quality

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

## Arrays — Python skill count 4, explode produces 19 records; collect_list ordering is not guaranteed.

```python
employees=[(1,"Ravi","IT",50000,["Python","AWS","PySpark"]),(2,"Priya","HR",40000,["Excel","PowerBI"]),(3,"Kiran","IT",60000,["Java","Python","Spark"]),(4,"Anita","Finance",55000,["SQL","Excel"]),(5,"Rahul","HR",45000,["Excel","Python"]),(6,"Sneha","IT",70000,["AWS","PySpark","Docker"]),(7,"Arjun","Finance",65000,["SQL","Python"]),(8,"Divya","HR",50000,["PowerBI","Excel"])]
employee_df=spark.createDataFrame(spark.sparkContext.parallelize(employees,4),["id","name","department","salary","skills"])
employee_df.printSchema()
employee_df.filter(F.array_contains("skills","Python")).show()
employee_df.withColumn("skill_count",F.size("skills")).show()
exploded=employee_df.select("id","name","department","salary",F.explode("skills").alias("skill"))
assert exploded.count()==19
exploded.groupBy("skill").agg(F.countDistinct("id")).show()
exploded.groupBy("id","name","department","salary").agg(F.collect_list("skill").alias("skills")).show()
```

## Structs and immutable DataFrames — flatten using address.* and append with unionByName.

```python
schema="id INT, name STRING, address STRUCT<city:STRING,state:STRING,pincode:INT>"
nested=spark.createDataFrame([(1,"Ravi",("Bengaluru","Karnataka",560105)),(2,"Priya",("Hyderabad","Telangana",500081))],schema)
nested.printSchema()
nested.select("id","name","address.*").show()
nested.unionByName(spark.createDataFrame([(3,"Anita",("Chennai","Tamil Nadu",600001))],schema)).show()
```

## Maps — aggregate starts at zero; explode gives key/value pairs; reconstruct with map_from_entries.

```python
salary_df=spark.createDataFrame([(1,"Ravi",{"Basic":30000,"HRA":15000,"Bonus":5000}),(2,"Priya",{"Basic":25000,"HRA":10000,"Bonus":5000}),(3,"Kiran",{"Basic":35000,"HRA":15000,"Bonus":10000}),(4,"Anita",{"Basic":35000,"HRA":15000,"Travel":5000}),(5,"Rahul",{"Basic":30000,"HRA":10000,"Bonus":5000})],"id INT, name STRING, salary_components MAP<STRING,INT>")
salary_df.withColumn("total_salary",F.aggregate(F.map_values("salary_components"),F.lit(0),lambda total,amount:total+amount)).show()
components=salary_df.select("id","name",F.explode("salary_components").alias("component","amount"))
components.groupBy("component").sum("amount").show()
components.groupBy("id","name").agg(F.map_from_entries(F.collect_list(F.struct("component","amount"))).alias("salary_components")).show()
```

## Nested JSON and explicit schema.

```python
from pathlib import Path
import json,tempfile
root=Path(tempfile.mkdtemp(prefix="day02-",dir="/home/jovyan/work"))
rows=[{"id":1,"name":"Ravi","address":{"city":"Bengaluru"},"skills":["Python","AWS"],"salary_components":{"Basic":30000,"HRA":15000,"Bonus":5000}},{"id":2,"name":"Priya","address":{"city":"Hyderabad"},"skills":["Excel"],"salary_components":{"Basic":25000,"HRA":10000,"Bonus":5000}}]
path=root/"employees.json"
path.write_text("\n".join(json.dumps(x) for x in rows)+"\n")
json_df=spark.read.schema("id LONG,name STRING,address STRUCT<city:STRING>,skills ARRAY<STRING>,salary_components MAP<STRING,LONG>").json(str(path))
json_df.select("id","name","address.*","skills","salary_components").withColumn("total_salary",F.aggregate(F.map_values("salary_components"),F.lit(0).cast("long"),lambda total,amount:total+amount)).show()
```

## Missing and inconsistent data — 11 unique rows; retain unknown salary rather than invent payroll.

```python
dirty_data=[(1,"Ravi","IT",50000,"Bengaluru"),(2,"Priya","hr",40000,"Hyderabad"),(3,"  Kiran  ","IT",None,"Bengaluru"),(4,"Anita","Finance",55000,None),(5,None,"HR",45000,"Hyderabad"),(6,"Sneha","it",70000,"Bengaluru"),(7,"Arjun","FINANCE",-65000,"Mumbai"),(8,"Divya"," HR ",50000,"Chennai"),(1,"Ravi","IT",50000,"Bengaluru"),(9,"Suresh",None,60000,"Chennai"),(10,"","IT",0,"Bengaluru"),(11,"Vijay","Finance",80000,"bangalore")]
dirty_df=spark.createDataFrame(dirty_data,["id","name","department","salary","city"])
dirty_df.select(*[F.count(F.when(F.col(c).isNull(),1)).alias(c) for c in dirty_df.columns]).show()
cleaned_df=(dirty_df.withColumn("name",F.trim("name")).withColumn("department",F.upper(F.trim("department"))).withColumn("city",F.regexp_replace(F.lower(F.trim("city")),"^bangalore$","bengaluru")).withColumn("name",F.when(F.col("name")=="",None).otherwise(F.col("name"))).withColumn("salary",F.when(F.col("salary")<=0,None).otherwise(F.col("salary"))).fillna({"name":"Unknown","department":"UNASSIGNED","city":"not available"}).dropDuplicates())
cleaned_df.orderBy("id").show(truncate=False)
assert cleaned_df.count()==11
```
