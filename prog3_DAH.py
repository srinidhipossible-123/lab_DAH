from pyspark.sql import SparkSession

# Create Spark Session
spark = SparkSession.builder.appName("StudentGradeMapReduce").getOrCreate()

# Spark Context
sc = spark.sparkContext

# Dataset
data = [
    "Alice 85",
    "Bob 72",
    "Charlie 60",
    "David 45",
    "Eva 55"
]

# Create RDD
rdd = sc.parallelize(data)

# Mapper Function
def mapper(line):
    name, marks = line.split()
    marks = int(marks)

    if marks >= 80:
        grade = "A"
    elif marks >= 60:
        grade = "B"
    elif marks >= 50:
        grade = "C"
    else:
        grade = "Fail"

    return (name, grade)

# Apply Map
mapped = rdd.map(mapper)

# Reduce Function (optional here since names are unique)
result = mapped.reduceByKey(lambda a, b: a)

# Output
print("Student Grades:")

for name, grade in result.collect():
    print(name, "->", grade)

# Stop Spark Session
spark.stop()