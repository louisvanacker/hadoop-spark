from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

spark = SparkSession.builder.appName("1-streaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("tx_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("step", IntegerType()),
    StructField("type", StringType()),
    StructField("amount", DoubleType()),
    StructField("sender_id", StringType()),
    StructField("receiver_id", StringType()),
    StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrig", DoubleType()),
    StructField("isFraud", IntegerType()),
])

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "transactions")
        .option("startingOffsets", "earliest")
        .load())

transactions = (brut
                .select(F.from_json(F.col("value").cast("string"), schema).alias("t"))
                .select("t.*")
                .withColumn("timestamp", F.to_timestamp("timestamp"))
                .filter(F.col("amount").isNotNull() & (F.col("amount") > 0))
                .filter(F.col("sender_id").isNotNull() & F.col("receiver_id").isNotNull())
                .withColumn("date", F.to_date("timestamp")))

stockage = (transactions.writeStream
            .format("parquet")
            .option("path", "hdfs://namenode:9000/datalake/transactions")
            .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/transactions")
            .partitionBy("date")
            .trigger(processingTime="30 seconds")
            .start())

metriques = (transactions
             .withWatermark("timestamp", "2 minutes")
             .groupBy(F.window("timestamp", "1 minute"), "type")
             .agg(F.count("*").alias("nb_transactions"),
                  F.round(F.sum("amount"), 2).alias("montant_total"),
                  F.sum("isFraud").alias("nb_fraudes")))

affichage = (metriques.writeStream
             .outputMode("update")
             .format("console")
             .option("truncate", "false")
             .trigger(processingTime="30 seconds")
             .start())

print("Streaming démarré : Kafka -> HDFS /datalake/transactions")
spark.streams.awaitAnyTermination()
