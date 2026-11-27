from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("2-graphe").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

MONGO = "mongodb://mongodb:27017"

tx = spark.read.parquet("hdfs://namenode:9000/datalake/transactions")

tx = tx.filter(F.col("type").isin("TRANSFER", "CASH_OUT"))

aretes = (tx.groupBy(F.col("sender_id").alias("Source"), F.col("receiver_id").alias("Target"))
            .agg(F.count("*").alias("nb_transactions"),
                 F.round(F.sum("amount"), 2).alias("Weight"),
                 F.max("isFraud").alias("fraude")))

degre_entrant = aretes.groupBy(F.col("Target").alias("Id")).agg(
    F.count("*").alias("degre_entrant"), F.sum("Weight").alias("montant_recu"))
emetteurs = aretes.select(F.col("Source").alias("Id"))
noeuds = (emetteurs.union(aretes.select(F.col("Target").alias("Id"))).distinct()
          .join(degre_entrant, "Id", "left")
          .fillna(0)
          .withColumn("Label", F.col("Id")))
comptes_fraude = (tx.filter("isFraud = 1")
                    .select(F.explode(F.array("sender_id", "receiver_id")).alias("Id"))
                    .distinct().withColumn("implique_fraude", F.lit(1)))
noeuds = noeuds.join(comptes_fraude, "Id", "left").fillna(0, subset=["implique_fraude"])


def ecrire_mongo(df, collection):
    (df.write.format("mongodb").mode("overwrite")
       .option("connection.uri", MONGO).option("database", "fraude")
       .option("collection", collection).save())


ecrire_mongo(noeuds, "noeuds")
ecrire_mongo(aretes, "aretes")

print(f"Graphe écrit dans MongoDB : {noeuds.count()} noeuds, {aretes.count()} arêtes")
print("Comptes recevant de l'argent du plus grand nombre de comptes (hubs potentiels) :")
noeuds.orderBy(F.desc("degre_entrant")).show(10)
