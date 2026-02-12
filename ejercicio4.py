from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("SparkTest").getOrCreate()
rdd = spark.sparkContext.textFile("dataset.txt")

data = rdd.map(lambda line: line.split("\t"))
df = data.map(lambda x: Row(id_retador = int(x[0]), id_retado = int(x[1]), puntos = int(x[2]), tiempo = int(x[3]))).toDF()

ALPHA = 0.1

no_duplicates = df.select("id_retador", "id_retado").distinct()

heroic_score = (
    df.select("id_retador").distinct().withColumnRenamed("id_retador", "id_player").withColumn("hs", F.lit(1))
)

avg_score_challenger = (
    df.groupBy("id_retador")
       .agg(F.sum("puntos").alias("total_puntos"), F.count("puntos").alias("puntos")).withColumn("avg_score_challenger", (F.col("total_puntos") + 1) / (F.col("puntos") + 1)).select("id_retador", "avg_score_challenger")
)

avg_score_challenged = avg_score_challenger.select(
    F.col("id_retador").alias("id_retado"),
    F.col("avg_score_challenger").alias("avg_score_challenged")
)

join_data = no_duplicates.join(avg_score_challenged, no_duplicates.id_retado == avg_score_challenged.id_retado, "left").join(avg_score_challenger, no_duplicates.id_retador == avg_score_challenger.id_retador, "left").select(no_duplicates["id_retador"], no_duplicates["id_retado"], F.coalesce(F.col("avg_score_challenger"), F.lit(1.0)).alias("avg_score_challenger"), F.coalesce(F.col("avg_score_challenged"), F.lit(1.0)).alias("avg_score_challenged"))

difference = 9999
i = 0
while difference > 0.1:
    new_heroic_score = join_data.join(heroic_score, heroic_score.id_player == join_data.id_retado, "left").withColumn("hs", F.coalesce(F.col("hs"), F.lit(1))).withColumn('aux_value', F.col("hs") * F.col('avg_score_challenger')  / F.col('avg_score_challenged')).groupBy("id_retador").agg(F.sum("aux_value").alias("aux_value")).withColumn("new_hs", F.lit(ALPHA) * F.col("aux_value") + F.lit(1 - ALPHA)).select("id_retador","new_hs").withColumnRenamed("id_retador", "id_player")

    difference = heroic_score.join(new_heroic_score, on="id_player").withColumn("difference", F.abs(F.col("hs") - F.col("new_hs"))).agg(F.max("difference").alias("max_difference")).collect()[0]["max_difference"]
    print(f"Iteration {i+1}, Max difference: {difference}")
    heroic_score = new_heroic_score.withColumnRenamed("new_hs", "hs")
    i += 1

heroic_score.orderBy(F.col("hs").desc()).limit(10).show()