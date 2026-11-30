# Performance optimization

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

## Classroom performance labs — baseline, Catalyst, shuffle tuning, joins, no-cache reports, salting, AQE and partition management. Use Spark UI to inspect each operation. For the full six-configuration benchmark, run the separate challenge notebook.

```python
transactions_df = spark.range(0, 10_000_000, 1, 4).select(
    F.col("id").alias("transaction_id"),
    (F.col("id") % 100000).alias("customer_id"),
    (F.col("id") % 1000).alias("product_id"),
    ((F.col("id") % 5000) + 100).alias("amount"),
    F.when(F.col("id") % 4 == 0, "South")
     .when(F.col("id") % 4 == 1, "North")
     .when(F.col("id") % 4 == 2, "East")
     .otherwise("West").alias("region")
)



transactions_df.show(10)



print("Total Records:", transactions_df.count())
print("Partitions:", transactions_df.rdd.getNumPartitions())



transactions_df.groupBy(
    F.spark_partition_id().alias("partition_id")
).count().orderBy("partition_id").show()



spark.sparkContext.setJobGroup(
    "LAB18",
    "Performance Baseline"
)



start = time.perf_counter()



transactions_df.groupBy("region").agg(
    F.sum("amount").alias("total_revenue"),
    F.count("*").alias("total_transactions"),
    F.avg("amount").alias("average_amount")
).show()



baseline_time = time.perf_counter() - start



print("Execution Time:", round(baseline_time, 3), "seconds")



query_df = transactions_df.select(
    "transaction_id",
    "customer_id",
    "product_id",
    "amount",
    "region"
).filter(
    F.col("amount") > 3000
).filter(
    F.col("region") == "South"
).select(
    "customer_id",
    "amount"
)



query_df.show(10)



query_df.explain("extended")



print(
    "Shuffle Partitions:",
    spark.conf.get("spark.sql.shuffle.partitions")
)



print(
    "AQE:",
    spark.conf.get("spark.sql.adaptive.enabled")
)



customer_revenue_df = transactions_df.groupBy(
    "customer_id"
).agg(
    F.sum("amount").alias("total_revenue"),
    F.count("*").alias("total_transactions")
)



customer_revenue_df.show(10)



customer_revenue_df.explain()



import time
from pyspark.sql import functions as F



spark.conf.set("spark.sql.adaptive.enabled", "false")



benchmark_results = []



for partitions in [1, 4, 8, 50, 200]\:



    spark.conf.set(
        "spark.sql.shuffle.partitions",
        str(partitions)
    )



    spark.sparkContext.setJobGroup(
        f"SHUFFLE-{partitions}",
        f"Shuffle Benchmark - {partitions} partitions"
    )



    start = time.perf_counter()



    result_df = transactions_df.groupBy(
        "customer_id"
    ).agg(
        F.sum("amount").alias("total_revenue")
    )



    # Force execution of the revenue calculation
    result = result_df.agg(
        F.count("*").alias("customers"),
        F.sum("total_revenue").alias("revenue")
    ).collect()[0]



    elapsed = round(time.perf_counter() - start, 3)



    benchmark_results.append(
        (partitions, elapsed, result["customers"])
    )



    print(
        f"Partitions: {partitions:3} | "
        f"Time: {elapsed:7.3f} sec | "
        f"Customers: {result['customers']}"
    )



benchmark_df = spark.createDataFrame(
    benchmark_results,
    ["shuffle_partitions", "execution_seconds", "customers"]
)



benchmark_df.orderBy("execution_seconds").show()



# Restore original configuration
spark.conf.set("spark.sql.shuffle.partitions", "4")



customers_df = spark.range(0, 100000, 1, 4).select(
    F.col("id").alias("customer_id"),



    F.concat(
        F.lit("Customer_"),
        F.col("id")
    ).alias("customer_name"),



    F.when(F.col("id") % 3 == 0, "Gold")
     .when(F.col("id") % 3 == 1, "Silver")
     .otherwise("Bronze").alias("membership")
)



customers_df.show(10)



print("Customers:", customers_df.count())
print("Transactions:", transactions_df.count())



# Disable automatic broadcast and adaptive execution
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "8")



spark.sparkContext.setJobGroup(
    "JOIN-SMJ",
    "Sort Merge Join Benchmark"
)



smj_df = transactions_df.hint("merge").join(
    customers_df,
    on="customer_id",
    how="inner"
)



start = time.perf_counter()



smj_result = smj_df.groupBy("membership").agg(
    F.sum("amount").alias("total_revenue"),
    F.count("*").alias("transactions")
)



smj_result.show()



smj_time = time.perf_counter() - start



print("Sort Merge Join Time:", round(smj_time, 3), "seconds")



smj_df.explain()






spark.sparkContext.setJobGroup(
    "JOIN-BHJ",
    "Broadcast Hash Join Benchmark"
)



bhj_df = transactions_df.join(
    F.broadcast(customers_df),
    on="customer_id",
    how="inner"
)



start = time.perf_counter()



bhj_result = bhj_df.groupBy("membership").agg(
    F.sum("amount").alias("total_revenue"),
    F.count("*").alias("transactions")
)



bhj_result.show()



bhj_time = time.perf_counter() - start



print("Broadcast Join Time:", round(bhj_time, 3), "seconds")



bhj_df.explain()



import time
from pyspark.sql import functions as F



spark.catalog.clearCache()



spark.conf.set("spark.sql.adaptive.enabled", "false")



analytics_df = transactions_df.join(
    F.broadcast(customers_df),
    on="customer_id",
    how="inner"
).select(
    "customer_id",
    "amount",
    "region",
    "membership"
)



def run_reports(df):



    df.groupBy("region").agg(
        F.sum("amount").alias("revenue")
    ).collect()



    df.groupBy("membership").agg(
        F.sum("amount").alias("revenue")
    ).collect()



    df.groupBy("customer_id").agg(
        F.sum("amount").alias("revenue")
    ).agg(
        F.max("revenue")
    ).collect()



spark.sparkContext.setJobGroup(
    "WITHOUT-CACHE",
    "Analytics Without Cache"
)



start = time.perf_counter()



run_reports(analytics_df)



without_cache_time = time.perf_counter() - start



print(
    "Without Cache:",
    round(without_cache_time, 3),
    "seconds"
)



from pyspark.sql import functions as F
import time



spark.catalog.clearCache()



spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "4")



skewed_df = spark.range(0, 10000000, 1, 4).select(
    F.col("id").alias("transaction_id"),



    F.when(
        F.col("id") < 9000000, 1
    ).otherwise(
        (F.col("id") % 99999) + 2
    ).alias("customer_id"),



    ((F.col("id") % 5000) + 100).alias("amount")
)



skewed_df.groupBy("customer_id").count() \\
    .orderBy(F.desc("count")).show(10)



salted_df = skewed_df.withColumn(
    "salt",
    F.when(
        F.col("customer_id") == 1,
        F.col("transaction_id") % 4
    ).otherwise(F.lit(0))
)



salted_df.filter(
    F.col("customer_id") == 1
).groupBy(
    "customer_id", "salt"
).count().orderBy("salt").show()



spark.conf.set("spark.sql.shuffle.partitions", "200")



spark.conf.set(
    "spark.sql.adaptive.coalescePartitions.enabled",
    "true"
)



for aqe in ["false", "true"]\:



    spark.conf.set(
        "spark.sql.adaptive.enabled", aqe
    )



    spark.sparkContext.setJobGroup(
        f"AQE-{aqe}",
        f"AQE Enabled: {aqe}"
    )



    query = transactions_df.groupBy("region").agg(
        F.sum("amount").alias("total_revenue"),
        F.count("*").alias("transactions")
    )



    start = time.perf_counter()



    result = query.collect()



    elapsed = time.perf_counter() - start



    print("\nAQE:", aqe)
    print("Execution Time:", round(elapsed, 3))
    print("Output Partitions:", query.rdd.getNumPartitions())



    query.explain()



from pyspark.sql import functions as F
import time



spark.catalog.clearCache()



# Disable AQE temporarily for controlled testing
spark.conf.set("spark.sql.adaptive.enabled", "false")



print("Records:", transactions_df.count())



print(
    "Current Partitions:",
    transactions_df.rdd.getNumPartitions()
)



coalesced_df = transactions_df.coalesce(2)



print(
    "New Partitions:",
    coalesced_df.rdd.getNumPartitions()
)



coalesced_df.groupBy(
    F.spark_partition_id().alias("partition_id")
).count().orderBy("partition_id").show()



coalesced_df.explain()



region_partitioned_df = transactions_df.repartition(
    8, "region"
)



region_partitioned_df.groupBy(
    F.spark_partition_id().alias("partition_id"),
    "region"
).count().orderBy("partition_id").show()



region_partitioned_df.explain()


```
