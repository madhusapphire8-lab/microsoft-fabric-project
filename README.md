# microsoft-fabric-project
silver layer
*entities = ["customers","orders","products","sales","churn" ]

*dfs = {}
for i in entities:
 dfs[i] = spark.read.csv(f"Files/bronze/{i}.csv",header=True,inferSchema=True)

 print(f"{i} dataframe is created")

* dfs.keys()

* for entity, df in dfs.items():
  df.write.format("delta").mode("overwrite").saveAsTable(f"Silver.{entity}")

  print(f"Delta table created: Silver.{entity}")

  gold layer

  df = spark.sql("SELECT * FROM Bronze.Silver.churn LIMIT 1000")
display(df)
df = spark.sql("SELECT * FROM Bronze.Silver.customers LIMIT 1000")
display(df)
df = spark.sql("SELECT * FROM Bronze.Silver.orders LIMIT 1000")
display(df)
df = spark.sql("SELECT * FROM Bronze.Silver.products LIMIT 1000")
display(df)
df = spark.sql("SELECT * FROM Bronze.Silver.sales LIMIT 1000")
display(df)

spark.read.table("Silver.customers").write.format("delta").mode("overwrite").saveAsTable("Gold.customers")
spark.read.table("Silver.orders").write.format("delta").mode("overwrite").saveAsTable("Gold.orders")
spark.read.table("Silver.churn").write.format("delta").mode("overwrite").saveAsTable("Gold.churn")
spark.read.table("Silver.products").write.format("delta").mode("overwrite").saveAsTable("Gold.products")
spark.read.table("Silver.sales").write.format("delta").mode("overwrite").saveAsTable("Gold.sales")


from pyspark.sql.functions import (
    min,max,sequence,explode,to_date,expr,year,month,dayofmonth,weekofyear,quarter,date_format,dayofweek 
    ) 

    Bounds = spark.read.table("Silver.orders").select(min("OrderDate").alias("min_date"),
         max("OrderDate").alias("max_date")
).collect()[0]


Calendar_df = (
    spark.createDataFrame
    ([(Bounds[0],Bounds[1])], ["start_date","end_date"])
    .select(
        explode(
    sequence(
        to_date("start_date"),
        to_date("end_date"),
        expr ("INTERVAL 1 DAY")
    )
).alias("date")                                                                                                                                                     
)
.withColumn("year", year("date"))
.withColumn("month", month("date"))
.withColumn("day",dayofmonth("date"))
.withColumn( "weekofyear", weekofyear("date"))
.withColumn("quarter", quarter("date"))
.withColumn("month_name", date_format("date", "MMMM"))
.withColumn("day_name", date_format("date","EEEE"))
.withColumn("day_of_week",dayofweek("date"))
.withColumn("year_month", date_format("date","yyyy-MM"))
)

display(Calendar_df)

Calendar_df.write.format("delta").mode("overwrite").saveAsTable("Gold.calender")
