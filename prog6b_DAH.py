from pyspark.sql import SparkSession

# Create Spark Session
spark = SparkSession.builder \
    .appName("MovieTagsAnalysis") \
    .getOrCreate()

# Spark Context
sc = spark.sparkContext

# -----------------------------
# Sample Movie Lens Data
# Format: (Movie Name, Tag)
# -----------------------------
movie_data = [
    ("Inception", "Sci-Fi"),
    ("Inception", "Thriller"),
    ("Titanic", "Romance"),
    ("Titanic", "Drama"),
    ("Avatar", "Sci-Fi"),
    ("Avatar", "Adventure"),
    ("Avatar", "Fantasy")
]

# Create RDD
movie_rdd = sc.parallelize(movie_data)

# -----------------------------
# Mapper Phase
# Emit (movie, tag)
# -----------------------------
mapped = movie_rdd.map(lambda x: (x[0], x[1]))

# -----------------------------
# Reducer Phase
# Group Tags by Movie
# -----------------------------
reduced = mapped.groupByKey().mapValues(list)

# Display Output
print("Movie Tags:")

for movie, tags in reduced.collect():
    print(movie, "->", tags)

# Stop Spark Session
spark.stop()