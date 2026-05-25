from pyspark.sql import SparkSession 
# Create Spark Session 
spark = SparkSession.builder \
.appName("WordFrequencyMapReduce") \
.getOrCreate() 
sc = spark.sparkContext 
# ----------------------------- 
# Load input file 
# ----------------------------- 
# Replace with your file path 
text_rdd = sc.textFile("input.txt") 
# ----------------------------- 
# MAP PHASE 
# Split lines into words 
# ----------------------------- 
words = text_rdd.flatMap(lambda line: line.split()) 
# Emit (word,1) 
word_pairs = words.map(lambda word: (word.lower(), 1)) 
# -----------------------------  
# REDUCE PHASE 
# Count frequencies 
# ----------------------------- 
word_counts = word_pairs.reduceByKey(lambda a, b: a + b) 
# ----------------------------- 
# Display Output 
# ----------------------------- 
for word, count in word_counts.collect() :
    print(word, "->", count) 
spark.stop()