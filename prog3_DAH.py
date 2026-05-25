from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder \
    .appName("MatrixMultiplicationMapReduce") \
    .master("local[1]") \
    .getOrCreate()

sc = spark.sparkContext

# -------------------------
# Example Matrices
# -------------------------

matrix1 = [
    [1, 2],
    [3, 4]
]

matrix2 = [
    [5, 6],
    [7, 8]
]

# -------------------------
# Convert matrices to indexed elements
# A -> (i,k,value)
# B -> (k,j,value)
# -------------------------

A = []
for i in range(len(matrix1)):
    for k in range(len(matrix1[0])):
        A.append(("A", i, k, matrix1[i][k]))

B = []
for k in range(len(matrix2)):
    for j in range(len(matrix2[0])):
        B.append(("B", k, j, matrix2[k][j]))

rddA = sc.parallelize(A)
rddB = sc.parallelize(B)

# -------------------------
# Mapper Phase
# -------------------------

def mapperA(x):
    tag, i, k, val = x
    m = len(matrix2[0])
    return [((i, j), ("A", k, val)) for j in range(m)]

def mapperB(x):
    tag, k, j, val = x
    n = len(matrix1)
    return [((i, j), ("B", k, val)) for i in range(n)]

mappedA = rddA.flatMap(mapperA)
mappedB = rddB.flatMap(mapperB)

mapped = mappedA.union(mappedB)

# -------------------------
# Shuffle & Group Phase
# -------------------------

grouped = mapped.groupByKey()

# -------------------------
# Reducer Phase
# -------------------------

def reducer(values):
    A_dict = {}
    B_dict = {}

    for v in values:
        if v[0] == "A":
            A_dict[v[1]] = v[2]
        else:
            B_dict[v[1]] = v[2]

    result = 0
    for k in A_dict:
        if k in B_dict:
            result += A_dict[k] * B_dict[k]

    return result

result = grouped.mapValues(reducer)

# -------------------------
# Collect and Print Result
# -------------------------

output = result.collect()

print("Result Matrix:")
for key, value in sorted(output):
    print(key, "=", value)

spark.stop()


# from pyspark.sql import SparkSession

# spark = SparkSession.builder \
#     .appName("MatrixMultiplication") \
#     .master("local[1]") \
#     .getOrCreate()

# sc = spark.sparkContext

# # Example matrices
# A = [[1,2],
#      [3,4]]

# B = [[5,6],
#      [7,8]]

# A_data = []
# for i in range(len(A)):
#     for k in range(len(A[0])):
#         A_data.append((i, k, A[i][k]))

# B_data = []
# for k in range(len(B)):
#     for j in range(len(B[0])):
#         B_data.append((k, j, B[k][j]))

# A_rdd = sc.parallelize(A_data)
# B_rdd = sc.parallelize(B_data)

# products = A_rdd.cartesian(B_rdd) \
#     .filter(lambda x: x[0][1] == x[1][0]) \
#     .map(lambda x: ((x[0][0], x[1][1]), x[0][2] * x[1][2]))

# result = products.reduceByKey(lambda a, b: a + b)

# print("Result Matrix:")
# for item in sorted(result.collect()):
#     print(item)

# spark.stop()