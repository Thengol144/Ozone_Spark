docker compose down -v --remove-orphans
docker compose up -d --scale datanode=3
sleep 15
docker compose exec om ozone admin datanode list






V1:

docker compose exec om bash

ozone sh volume create /goodreads
ozone sh bucket create /goodreads/data
ozone sh bucket list /goodreads

exit

docker compose cp Data/author.csv om:/tmp/author.csv
docker compose cp Data/book.csv om:/tmp/book.csv
docker compose cp Data/reviews.csv om:/tmp/reviews.csv
docker compose cp Data/user.csv om:/tmp/user.csv

docker compose exec om bash

ozone sh key put /goodreads/data/author.csv /tmp/author.csv
ozone sh key put /goodreads/data/book.csv /tmp/book.csv
ozone sh key put /goodreads/data/reviews.csv /tmp/reviews.csv
ozone sh key put /goodreads/data/user.csv /tmp/user.csv
ozone sh key list /goodreads/data




V2:

docker compose exec om bash

ozone sh volume create /goodreads 2>/dev/null || true
ozone sh bucket create /goodreads/data 2>/dev/null || true
ozone sh bucket list /goodreads

exit

docker compose cp Data/author.csv om:/tmp/author.csv
docker compose cp Data/book.csv om:/tmp/book.csv
docker compose cp Data/reviews.csv om:/tmp/reviews.csv
docker compose cp Data/user.csv om:/tmp/user.csv

docker compose exec om bash

ozone sh key put /goodreads/data/author.csv /tmp/author.csv
ozone sh key put /goodreads/data/book.csv /tmp/book.csv
ozone sh key put /goodreads/data/reviews.csv /tmp/reviews.csv
ozone sh key put /goodreads/data/user.csv /tmp/user.csv
ozone sh key list /goodreads/data






Ejecución ejercicio:

sudo rm -rf output
sudo rm -rf output/grafo_autores_revisores

docker compose exec master spark-submit \
  --master spark://master:7077 \
  --jars /workspace/ozone-deps/ozone-client.jar \
  --conf spark.driver.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  --conf spark.executor.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  /workspace/ejercicios/grafo_autores_revisores.py 2>&1 | grep -vE " (INFO|WARN) "

docker compose exec master spark-submit \
  --master spark://master:7077 \
  --jars /workspace/ozone-deps/ozone-client.jar \
  --conf spark.driver.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  --conf spark.executor.extraClassPath=/workspace/ozone-deps:/workspace/ozone-deps/ozone-client.jar \
  /workspace/ejercicios/ejercicio_completo.py 2>&1 | grep -vE " (INFO|WARN) "