from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("SparkTest").getOrCreate()
rdd = spark.sparkContext.textFile("dataset.txt")

data = rdd.map(lambda line: line.split("\t"))
df = data.map(lambda x: Row(id_retador = int(x[0]), id_retado = int(x[1]), puntos = int(x[2]), tiempo = int(x[3]))).toDF()

H = 12
retador = (
    df.groupBy("id_retador").agg(F.count_distinct("id_retado").alias("oponente_retado")).filter(F.col("oponente_retado") >= H).orderBy(F.col("oponente_retado").desc())
)

retador.show()