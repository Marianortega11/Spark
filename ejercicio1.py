
from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("SparkTest").getOrCreate()
rdd = spark.sparkContext.textFile("dataset.txt")

data = rdd.map(lambda line: line.split("\t"))
df = data.map(lambda x: Row(id_retador = int(x[0]), id_retado = int(x[1]), puntos = int(x[2]), tiempo = int(x[3]))).toDF()

retador = (
    df.groupBy("id_retador")
      .count()
      .agg(
          F.max_by(F.col("id_retador"), F.col("count")).alias("id_with_max_count"),
          F.max("count").alias("max_count")
      )
)

retado = (
    df.groupBy("id_retado")
      .count()
      .agg(
          F.max_by(F.col("id_retado"), F.col("count")).alias("id_with_max_count"),
          F.max("count").alias("max_count")
      )
)

retador.show()
retado.show()

