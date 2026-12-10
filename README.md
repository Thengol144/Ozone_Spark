docker compose down -v --remove-orphans
docker compose up -d --scale datanode=3
sleep 15
docker compose exec om ozone admin datanode list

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


En una terminal lanzamos el master:

docker run -it --rm --memory 2Gb --cpus 1 -p 9090:4040 -p 7077:7077 -p 8080:8080 --network ozone_spark_default -v "$(pwd)":/workspace -w /workspace --name master ubuntu

apt update
apt install openjdk-17-jdk curl wget nano -y

cd /opt
rm -f spark-3.5.7-bin-hadoop3.tgz
curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz -o spark-3.5.7-bin-hadoop3.tgz || \
curl -fsSL https://dlcdn.apache.org/spark/spark-4.2.1/spark-4.2.1-bin-hadoop3.tgz -o spark-4.2.1-bin-hadoop3.tgz
ls -lh /opt/spark*.tgz

./sbin/start-master.sh -h master



En otra terminal lanzamos el worker 1:

docker run -it --rm --memory 2Gb --cpus 1 --network ozone_spark_default -v "$(pwd)":/workspace -w /workspace --name worker1 ubuntu

apt update
apt install openjdk-17-jdk curl wget nano -y

cd /opt
rm -f spark-3.5.7-bin-hadoop3.tgz
curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz -o spark-3.5.7-bin-hadoop3.tgz || \
curl -fsSL https://dlcdn.apache.org/spark/spark-4.2.1/spark-4.2.1-bin-hadoop3.tgz -o spark-4.2.1-bin-hadoop3.tgz
ls -lh /opt/spark*.tgz

./sbin/start-worker.sh spark://master:7077



En otra terminal lanzamos el worker 2:

docker run -it --rm --memory 2Gb --cpus 1 --network ozone_spark_default -v "$(pwd)":/workspace -w /workspace --name worker2 ubuntu

apt update
apt install openjdk-17-jdk curl wget nano -y

cd /opt
rm -f spark-3.5.7-bin-hadoop3.tgz
curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz -o spark-3.5.7-bin-hadoop3.tgz || \
curl -fsSL https://dlcdn.apache.org/spark/spark-4.2.1/spark-4.2.1-bin-hadoop3.tgz -o spark-4.2.1-bin-hadoop3.tgz
ls -lh /opt/spark*.tgz

./sbin/start-worker.sh spark://master:7077




En la principal:


mkdir -p ./ozone-jars
docker ps --format '{{.Names}}'

docker cp ozone-om:/opt/hadoop/share/ozone/lib/. ./ozone-jars/
ls -lh ./ozone-jars/ozone-filesystem-hadoop3*.jar



En todas las terminales de los nodos master, worker 1 y worker2, ver que los JARs son visibles tambien:

ls -lh /workspace/ozone-jars/ozone-filesystem-hadoop3*.jar

En el master:

PROTO3_JAR="/workspace/ozone-jars/protobuf-java-3.19.6.jar"
PROTO3_UTIL_JAR="/workspace/ozone-jars/protobuf-java-util-3.19.6.jar"
OZONE_JARS=$(ls /workspace/ozone-jars/*.jar | grep -vE '/(jackson-|protobuf-java-2\.5\.0)' | tr '\n' ',')

./bin/pyspark \
  --master spark://master:7077 \
  --jars "$OZONE_JARS" \
  --conf spark.driver.extraClassPath="/workspace/ozone-jars/ozone-filesystem-hadoop3-1.4.1.jar:/workspace/ozone-jars/ozone-filesystem-hadoop3-client-1.4.1.jar:${PROTO3_JAR}:${PROTO3_UTIL_JAR}" \
  --conf spark.executor.extraClassPath="/workspace/ozone-jars/ozone-filesystem-hadoop3-1.4.1.jar:/workspace/ozone-jars/ozone-filesystem-hadoop3-client-1.4.1.jar:${PROTO3_JAR}:${PROTO3_UTIL_JAR}" \
  --conf spark.hadoop.fs.defaultFS=ofs://om \
  --conf spark.hadoop.ozone.om.address=om \
  --conf spark.hadoop.ozone.scm.names=scm


Pruebas ya dentro de spark:


Comprobar lectura de los 4 CSV desde ofs://om/goodreads/data/:

for name in ["author.csv", "book.csv", "reviews.csv", "user.csv"]:
    rdd = sc.textFile(f"ofs://om/goodreads/data/{name}")
    print(f"=== {name} ===")
    print("Primera linea:", rdd.first())
    print("Total lineas:", rdd.count())

Ver dos líneas de book.csv y reviews.csv para identificar columnas:

for name in ["book.csv", "reviews.csv"]:
    rdd = sc.textFile(f"ofs://om/goodreads/data/{name}")
    print(f"--- {name} ---")
    for line in rdd.take(2):
        print(line)




















docker network create spark-net 2>/dev/null || true
docker rm -f master worker1 worker2 2>/dev/null || true



Terminal master:

docker run -it --rm --memory 2Gb --cpus 1 \
  -p 9090:4040 -p 7077:7077 -p 8080:8080 \
  --network sparknet --name master \
  -v "$(pwd):/workspace" \
  ubuntu

Dentro del root:

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
apt update && apt install -y --no-install-recommends openjdk-17-jre-headless wget ca-certificates python3
cd /opt
wget https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz
tar -xf spark-3.5.7-bin-hadoop3.tgz
cd spark-3.5.7-bin-hadoop3
./sbin/start-master.sh -h master

Elegimos Europe y Madrid.

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
cd /opt/spark-3.5.7-bin-hadoop3
./sbin/start-master.sh -h master --port 7077 --webui-port 8080


Master v2:

docker run -it --rm --memory 2Gb --cpus 1 \
  -p 9090:4040 -p 7077:7077 -p 8080:8080 \
  --network sparknet --name master \
  -v "$(pwd):/workspace" \
  ubuntu:24.04


export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
apt update && apt install -y --no-install-recommends openjdk-17-jre-headless wget ca-certificates python3
cd /opt
wget https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz
tar -xf spark-3.5.7-bin-hadoop3.tgz
cd spark-3.5.7-bin-hadoop3
./sbin/start-master.sh -h master

cd /opt/spark-3.5.7-bin-hadoop3
./bin/pyspark --master spark://master:7077






Terminal worker 1:

docker run -it --rm --memory 2Gb --cpus 1 \
  --network sparknet --name worker1 \
  -v "$(pwd):/workspace" \
  ubuntu:24.04

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
apt update && apt install -y --no-install-recommends openjdk-17-jre-headless wget ca-certificates python3
cd /opt
wget https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz
tar -xf spark-3.5.7-bin-hadoop3.tgz
cd spark-3.5.7-bin-hadoop3
./sbin/start-worker.sh spark://master:7077

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
cd /opt/spark-3.5.7-bin-hadoop3
./sbin/start-worker.sh spark://master:7077



Terminal worker 2:

docker run -it --rm --memory 2Gb --cpus 1 \
  --network sparknet --name worker2 \
  -v "$(pwd):/workspace" \
  ubuntu:24.04

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
apt update && apt install -y --no-install-recommends openjdk-17-jre-headless wget ca-certificates python3
cd /opt
wget https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz
tar -xf spark-3.5.7-bin-hadoop3.tgz
cd spark-3.5.7-bin-hadoop3
./sbin/start-worker.sh spark://master:7077

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
cd /opt/spark-3.5.7-bin-hadoop3
./sbin/start-worker.sh spark://master:7077






docker compose exec master spark-submit \
  --master spark://master:7077 \
  --py-files /workspace/ejercicios/common.py \
  /workspace/ejercicios/ejemplo.py


docker compose exec master spark-submit \
  --master spark://master:7077 \
  --py-files /workspace/ejercicios/common.py \
  /workspace/ejercicios/ejemplo.py 2>&1 | grep -vE " (INFO|WARN) "
