from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

spark = SparkSession.builder.appName("4-scoring").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

modele = PipelineModel.load("hdfs://namenode:9000/modeles/fraude")
moyennes = spark.read.parquet("hdfs://namenode:9000/modeles/moyennes_comptes").cache()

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

transactions = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", "kafka:9092")
                .option("subscribe", "transactions")
                .option("startingOffsets", "latest")
                .load()
                .select(F.from_json(F.col("value").cast("string"), schema).alias("t"))
                .select("t.*")
                .withColumn("timestamp", F.to_timestamp("timestamp"))
                .filter(F.col("amount").isNotNull() & (F.col("amount") > 0)))

probabilite_fraude = F.udf(lambda v: float(v[1]), DoubleType())


def scorer(lot, numero):
    lot = (lot.join(moyennes, "sender_id", "left")
              .withColumn("ecart_moyenne", F.col("amount") / F.coalesce("moyenne_compte", "amount"))
              .withColumn("freq_horaire", F.count("*").over(Window.partitionBy("sender_id", "step")))
              .withColumn("compte_vide", (F.col("newbalanceOrig") == 0).cast("int")))

    alertes = (modele.transform(lot)
               .filter("prediction = 1")
               .withColumn("score_risque", F.round(probabilite_fraude("probability"), 3))
               .select("tx_id", "timestamp", "type", "amount", "sender_id", "receiver_id",
                       "oldbalanceOrg", "newbalanceOrig", F.round("ecart_moyenne", 1).alias("ecart_moyenne"),
                       "freq_horaire", "compte_vide", "score_risque", "isFraud")
               .withColumn("traitee", F.lit(False))
               .cache())

    nb = alertes.count()
    if nb > 0:
        (alertes.write.format("mongodb").mode("append")
         .option("connection.uri", "mongodb://mongodb:27017").option("database", "fraude")
         .option("collection", "alertes").save())
    print(f"[lot {numero}] {lot.count()} transactions analysées -> {nb} fraude(s) détectée(s)")


requete = (transactions.writeStream
           .foreachBatch(scorer)
           .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/scoring")
           .trigger(processingTime="10 seconds")
           .start())

print("Scoring temps réel démarré : chaque transaction Kafka passe dans le modèle")
requete.awaitTermination()
