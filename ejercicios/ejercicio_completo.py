#from common import get_spark, parse_csv_line
import csv
import io
from pyspark.sql import SparkSession

def main():
    
    spark = SparkSession.builder.appName("ejercicio_completo").getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    
    sc = spark.sparkContext

    # GENERACIÓN DEL GRAFO DE AUTORES Y RESEÑADORES

    libros = sc.textFile("ofs://om/goodreads/data/book.csv")
    cabecera_libros = libros.first()
    #Autores con formato (book_id, author_id)
    autores = libros.filter(lambda fila: fila != cabecera_libros).map(parse_csv_line).map(lambda cols: (cols[0].strip(), cols[15].strip())).distinct()

    resenyas = sc.textFile("ofs://om/goodreads/data/reviews.csv")
    cabecera_revisores = resenyas.first()
    # Reseñas con formato (book_id, user_id)
    resenyas = resenyas.filter(lambda fila: fila != cabecera_revisores).map(parse_csv_line).map(lambda cols: (cols[2].strip(), cols[1].strip())).distinct()

    # Unión entre autores y reseñas con formato (book_id, (author_id, user_id))
    union = autores.join(resenyas)
    # Grafo con formato (author_id, user_id)
    grafo = union.map(lambda cols: (cols[1][0], cols[1][1])).distinct().sortByKey()


    print("\n\tTOTAL ARISTAS:", grafo.count())

    grafo.map(lambda e: f"(author_id: {e[0]}, user_id:{e[1]})").coalesce(1).saveAsTextFile("file:///workspace/output/grafo_autores_revisores")



    # GENERACIÓN DE LA DISTRIBUCIÓN DE REVISORES POR AUTOR

    # Revisores por autor con formato (author_id, cantidad_revisores)
    revisores_por_autor = grafo.map(lambda e: (e[0], 1)).reduceByKey(lambda a, b: a + b)

    # Distribución de revisores por autor con formato (cantidad_revisores, cantidad_autores)
    distribucion = revisores_por_autor.map(lambda e: (e[1], 1)).reduceByKey(lambda a, b: a + b).sortByKey()

    print("\n\tDISTRIBUCIÓN (cantidad_revisores, cantidad_autores):", distribucion.collect())

    revisores_por_autor.map(lambda e: f"(author_id: {e[0]}, cantidad_revisores:{e[1]})").coalesce(1).saveAsTextFile("file:///workspace/output/revisores_por_autor")



    # GENERACIÓN DE LA CANTIDAD DE RESEÑAS POR AUTOR

    # Reseñas por autor con formato (author_id, cantidadreseñas)
    resenyas_por_autor = union.map(lambda e: (e[1][0], 1)).reduceByKey(lambda a, b: a + b)
    
    resenyas_por_autor.map(lambda e: f"(author_id: {e[0]}, cantidad_reseñas:{e[1]})").coalesce(1).saveAsTextFile("file:///workspace/output/resenyas_por_autor")



    # GENERACIÓN DE RECOMENDACIONES con formato ((user_id_1, user_id_2), (autores_comunes, autores_recomendados_al_usuario_2, autores_recomendados_al_usuario_1))
    
    # Generación de autores por usuario con formato (user_id, conjunto_autores_evaluados)
    autores_por_usuario = grafo.map(lambda e: (e[1], e[0])).groupByKey().mapValues(set)

    recomendaciones = (
        autores_por_usuario.cartesian(autores_por_usuario)
        .filter(lambda e: e[0][0] < e[1][0])
        .map(lambda e: (
            (e[0][0], e[1][0]), 
            (
                e[0][1] & e[1][1],
                e[1][1] - e[0][1],
                e[0][1] - e[1][1],
            )
        ))
        .filter(lambda e: len(e[1][0]) >= 2)
    )

    print("\n\tTOTAL RECOMENDACIONES:", recomendaciones.count(), "\n")

    recomendaciones.map(lambda e: f"((user_id_1: {e[0][0]}, user_id_2: {e[0][1]}), (autores_comunes: {e[1][0]}, autores_recomendados_al_usuario_1: {e[1][1]}, autores_recomendados_al_usuario_2: {e[1][2]}))").coalesce(1).saveAsTextFile("file:///workspace/output/recomendaciones")

    spark.stop()


def parse_csv_line(line: str):
    return next(csv.reader(io.StringIO(line)))

if __name__ == "__main__":
    main()
