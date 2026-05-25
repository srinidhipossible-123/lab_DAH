from pyspark.sql import SparkSession

# Create Spark Session
spark = SparkSession.builder \
    .appName("WeatherDataMining") \
    .getOrCreate()

# Spark Context
sc = spark.sparkContext

# -----------------------------
# Sample Weather Data
# Format: (Day, Temperature)
# -----------------------------
weather_data = [
    ("Monday", 38),
    ("Tuesday", 28),
    ("Wednesday", 15),
    ("Thursday", 33),
    ("Friday", 20),
    ("Saturday", 42),
    ("Sunday", 10)
]

# Create RDD
weather_rdd = sc.parallelize(weather_data)

# -----------------------------
# Mapper Function
# -----------------------------
def weather_condition(data):
    day, temp = data

    if temp > 35:
        message = "Hot Day"
    elif temp >= 25:
        message = "Pleasant Weather"
    elif temp >= 15:
        message = "Cool Day"
    else:
        message = "Cold Day"

    return (day, temp, message)

# Apply Map Function
result = weather_rdd.map(weather_condition)

# Display Output
print("Weather Conditions:")

for record in result.collect():
    print(f"Day: {record[0]}, Temp: {record[1]}°C -> {record[2]}")

# Stop Spark Session
spark.stop()