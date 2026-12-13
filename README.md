
Lanzamiento de la infraestructura desde cero:

docker compose down -v --remove-orphans
docker compose up -d --scale datanode=3
sleep 15
docker compose exec om ozone admin datanode list

Montaje de archivos en Ozone, desde la terminal:

docker compose exec om bash

Dentro de la consola del contenedor:

ozone sh volume create /goodreads
ozone sh bucket create /goodreads/data
ozone sh bucket list /goodreads

Sales de la consola del contenedor:

exit

docker compose cp Data/author.csv om:/tmp/author.csv
docker compose cp Data/book.csv om:/tmp/book.csv
docker compose cp Data/reviews.csv om:/tmp/reviews.csv
docker compose cp Data/user.csv om:/tmp/user.csv

docker compose exec om bash

Dentro de la consola del contenedor:

ozone sh key put /goodreads/data/author.csv /tmp/author.csv
ozone sh key put /goodreads/data/book.csv /tmp/book.csv
ozone sh key put /goodreads/data/reviews.csv /tmp/reviews.csv
ozone sh key put /goodreads/data/user.csv /tmp/user.csv
ozone sh key list /goodreads/data

exit


Ejecución ejercicio en Spark (obligatoria la eliminación de output):

sudo rm -rf output

docker compose exec master spark-submit \
  --master spark://master:7077 \
  --jars /workspace/ozone-deps/ozone-client.jar \
  --conf spark.driver.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  --conf spark.executor.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  /workspace/ejercicios/ejercicio_completo.py 2>&1 | grep -vE " (INFO|WARN) "


O si se prefiere ejecutar desde destro de la consola del máster:

docker compose exec master bash

rm -rf output

spark-submit \
  --master spark://master:7077 \
  --jars /workspace/ozone-deps/ozone-client.jar \
  --conf spark.driver.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  --conf spark.executor.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  /workspace/ejercicios/ejercicio_completo.py 2>&1 | grep -vE " (INFO|WARN) "
