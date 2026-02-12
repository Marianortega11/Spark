from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("SparkTest").getOrCreate()
rdd = spark.sparkContext.textFile("dataset.txt")

data = rdd.map(lambda line: line.split("\t"))
df = data.map(lambda x: Row(id_retador = int(x[0]), id_retado = int(x[1]), puntos = int(x[2]), tiempo = int(x[3]))).toDF()

res = (df.groupBy("id_retador")
       .agg(F.sum("puntos").alias("total_puntos"), F.count("puntos").alias("puntos"))).withColumn("resultado", (F.col("total_puntos") + 1) / (F.col("puntos") + 1)).select("id_retador", "resultado").agg(F.max_by(F.col("id_retador"), F.col("resultado")).alias("jugador"), F.max("resultado").alias("resultado"))

res.show()