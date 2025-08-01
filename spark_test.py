from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import row_number
from pyspark.sql.types import StringType
from py4j.protocol import Py4JJavaError

# For local execution with all available cores
spark = SparkSession.builder \
    .appName("LocalSparkHadoop") \
    .master("local[*]") \
    .config("fs.default", "hdfs://localhost:9000") \
    .getOrCreate()
    # .enableHiveSupport() \

# If you want to explicitly set Hadoop configurations for your SparkSession:
# spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://localhost:9000")

# Example: Reading from local HDFS
try:
    df = spark.read.csv("hdfs://localhost:9000/user/keith/my_data.csv", header=True, inferSchema=True)
    df.show()
except Exception as e:
    print(f"Could not read from HDFS: {e}")

try:
    df = spark.read.parquet("hdfs://localhost:9000/user/keith/my_data.parquet")
    df.groupBy("gender").count().show()
except Exception as e:
    print(f"Could not read from HDFS: {e}")


try:
    df = spark.read.parquet("hdfs://localhost:9000/user/keith/my_data.parquet")
    df = df.groupBy("gender").count()
    print(df.select(df['count'].cast(StringType())).collect())
except Exception as e:
    print(f"Could not read from HDFS: {e}")


try:
    df = spark.read.parquet("hdfs://localhost:9000/user/keith/my_data2.parquet/gender=male")
    df.show()
except Exception as e:
    print(f"Could not read from HDFS: {e}")

try:
    df = spark.read.parquet("hdfs://localhost:9000/user/keith/my_data2.parquet")
    df.show()
except Exception as e:
    print(f"Could not read from HDFS: {e}")

try:
    df = spark.read.parquet("hdfs://localhost:9000/user/keith/my_data2.parquet")
    window = Window.partitionBy("gender").orderBy("id")
    df.withColumn("rn", row_number().over(window)).where("rn = 1").show()
except Exception as e:
    print(f"Could not read from HDFS: {e}")

# Example: Writing to local HDFS
data = [("Alice", 1, "female"), ("Bob", 2, "male"), ("Fiona", 3, "female"), ("Caleb", 4, "male"), ("Diana", 5, "female"), ("Eden", 6, "male"), ("Grace", 7, "female"), ("Hercules", 8, "male")]
df_write = spark.createDataFrame(data, ["name", "id", "gender"])
try:
    df_write.write.partitionBy("gender").mode("overwrite").format("parquet").save("hdfs://localhost:9000/user/keith/my_data2.parquet")
except Py4JJavaError as e:
    print(e)

spark.stop()