from pyspark.sql import SparkSession

# Create Spark Session
spark = SparkSession.builder.appName("MaxTemperature").getOrCreate()

# Spark Context
sc = spark.sparkContext

# Dataset
data = [
    "2020 30",
    "2020 35",
    "2021 28",
    "2021 40",
    "2022 33"
]

# Create RDD
rdd = sc.parallelize(data)

# Mapper Function
def mapper(line):
    year, temp = line.split()
    return (year, int(temp))

# Apply Map
mapped = rdd.map(mapper)

# Reducer Function (Find Maximum Temperature)
result = mapped.reduceByKey(lambda a, b: max(a, b))

# Output
print("Maximum Temperature per Year:")

for year, temp in result.collect():
    print(year, "->", temp)

# Stop Spark Session
spark.stop()