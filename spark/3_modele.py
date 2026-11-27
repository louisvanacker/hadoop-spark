from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("3-modele").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("hdfs://namenode:9000/datalake/transactions").dropDuplicates(["tx_id"])

compte = Window.partitionBy("sender_id")
compte_heure = Window.partitionBy("sender_id", "step")
df = (df
      .withColumn("moyenne_compte", F.avg("amount").over(compte))
      .withColumn("ecart_moyenne", F.col("amount") / F.col("moyenne_compte"))
      .withColumn("freq_horaire", F.count("*").over(compte_heure))
      .withColumn("compte_vide", (F.col("newbalanceOrig") == 0).cast("int")))

features = ["amount", "oldbalanceOrg", "newbalanceOrig", "ecart_moyenne",
            "freq_horaire", "compte_vide", "step", "type_index"]

taux_fraude = df.filter("isFraud = 1").count() / df.count()
df = df.withColumn("poids", F.when(F.col("isFraud") == 1, 1 - taux_fraude).otherwise(taux_fraude))
print(f"{df.count()} transactions, taux de fraude = {taux_fraude:.2%}")

train, test = df.randomSplit([0.8, 0.2], seed=42)

indexeur = StringIndexer(inputCol="type", outputCol="type_index", handleInvalid="keep")
assembleur = VectorAssembler(inputCols=features, outputCol="features")

modeles = {
    "Régression Logistique": LogisticRegression(labelCol="isFraud", weightCol="poids", maxIter=50),
    "Random Forest": RandomForestClassifier(labelCol="isFraud", weightCol="poids", numTrees=50, maxDepth=8, seed=42),
}

evaluateur = BinaryClassificationEvaluator(labelCol="isFraud", metricName="areaUnderROC")
resultats = {}

for nom, algo in modeles.items():
    modele = Pipeline(stages=[indexeur, assembleur, algo]).fit(train)
    pred = modele.transform(test)

    auc = evaluateur.evaluate(pred)
    vp = pred.filter("isFraud = 1 AND prediction = 1").count()
    fn = pred.filter("isFraud = 1 AND prediction = 0").count()
    fp = pred.filter("isFraud = 0 AND prediction = 1").count()
    vn = pred.filter("isFraud = 0 AND prediction = 0").count()
    rappel = vp / (vp + fn) if vp + fn else 0
    precision = vp / (vp + fp) if vp + fp else 0

    print(f"\n===== {nom} =====")
    print(f"AUC = {auc:.4f} | Rappel = {rappel:.4f} | Précision = {precision:.4f}")
    print("Matrice de confusion :")
    print("              prédit 0   prédit 1")
    print(f"  réel 0    {vn:>10} {fp:>10}")
    print(f"  réel 1    {fn:>10} {vp:>10}")
    resultats[nom] = (rappel, auc, pred, modele)

importances = resultats["Random Forest"][3].stages[-1].featureImportances.toArray()
print("\nImportance des variables (Random Forest) :")
for nom_var, imp in sorted(zip(features, importances), key=lambda x: -x[1]):
    print(f"  {nom_var:<16} {imp:.3f}")

meilleur = max(resultats, key=lambda n: (resultats[n][0], resultats[n][1]))
print(f"\nModèle retenu (meilleur rappel) : {meilleur}")

resultats[meilleur][3].write().overwrite().save("hdfs://namenode:9000/modeles/fraude")
(df.groupBy("sender_id").agg(F.avg("amount").alias("moyenne_compte"))
   .write.mode("overwrite").parquet("hdfs://namenode:9000/modeles/moyennes_comptes"))
print("Modèle sauvegardé sur HDFS : /modeles/fraude")
