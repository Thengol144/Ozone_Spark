import csv
import io
from pyspark.sql import SparkSession


def get_spark(app_name: str):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_csv_line(line: str):
    return next(csv.reader(io.StringIO(line)))


def load_books_rdd(sc, path: str = "file:///workspace/Data/book.csv"):
    books = sc.textFile(path)
    header = books.first()
    return books.filter(lambda line: line != header).map(parse_csv_line)
