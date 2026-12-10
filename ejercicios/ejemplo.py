from common import get_spark, load_books_rdd


def main():
    spark = get_spark("ej01_conteos")
    sc = spark.sparkContext

    books_rdd = load_books_rdd(sc)
    # 10 = publication_year, 12 = average_rating
    high_rated = books_rdd.filter(lambda cols: _parse_float(cols, 12) > 4.2)

    print("Total libros:", books_rdd.count())
    print("Libros con rating > 4.2:", high_rated.count())

    spark.stop()


def _parse_float(cols, idx):
    try:
        return float(cols[idx])
    except (IndexError, ValueError):
        return -1.0


if __name__ == "__main__":
    main()
