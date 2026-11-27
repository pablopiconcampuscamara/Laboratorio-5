# Migración de ingestión batch a Event Streaming con Apache Kafka 4.0 (KRaft)


## Cómo reproducir el entorno paso a paso

### 1. Levantar el contenedor de Kafka
Desde la raíz del proyecto, arranca el docker definido en `docker-compose.yml`:

```
docker compose up -d kafka
```

### 2. Crear el Topic `telemetria-frio`
Crea el topic con 3 particiones y factor de replicación 1 dentro del contenedor de `kafka`:

```
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic telemetria-frio \
  --partitions 3 --replication-factor 1
```

### 3. Preparar el entorno de Python
Instalar todas las librerías que el código python nos pide para ejecutar:


### 4. Ejecutar consumidores, productor y prueba de reequilibrio
1. Abrir dos terminales y arrancar en ambos el consumidor dentro del grupo `grupo-alertas-frio`:
   ```
   python src/consumidor_alertas.py
   ```
2. En una tercera terminal, ejecutar el productor para simular los 4 camiones (`CAM-01` a `CAM-04`, con 60 eventos en total con 8 anomalías controladas por encima de -18 Cº):
   ```bash
   python src/productor_frio.py
   ```
3. A mitad de ejecución (alrededor de la tira 7 u 8), detener uno de los consumidores con `Ctrl + C` para provocar un reequilibrio en caliente y comprobar en `evidencias/alertas_detectadas.log` que el consumidor superviviente recoge todas las particiones y guarda las 8 alertas sin perder datos.

---

## Análisis arquitectónico

### 1. HDFS frente a Kafka: Solución al *Small Files Problem*
En HDFS, toda la información sobre dónde está cada archivo y sus bloques se guarda directamente en la memoria RAM del NameNode (ocupando unos 150 bytes por cada fichero o bloque). Como cada camión de FríoSur mandaba un CSV pequeño cada minuto, se generaban miles de archivos diminutos al día que acababan saturando la memoria del NameNode y ralentizando todo el clúster.

Apache Kafka soluciona esto actuando como un colchón (*buffer*) de ingestión. En lugar de crear un archivo por cada lectura, Kafka va escribiendo todos los mensajes seguidos al final de un registro continuo en disco, agrupándolos en segmentos grandes. De esta forma, no se sobrecargan los metadatos y luego, Apache Spark puede leer esos datos en bloque y guardarlos en HDFS ya compactados en archivos grandes (por ejemplo, en formato Parquet).

### 2. Claves y paralelismo en Kafka
* **¿Qué ocurriría si quitáramos el parámetro `key` del productor?**
  Al pasar `key=vehiculo`, Kafka calcula un *hash* con la matrícula del camión y envía siempre todas las lecturas de ese mismo vehículo a la misma partición. Como dentro de una partición los mensajes se guardan en estricto orden de llegada, aseguramos el orden cronológico de cada camión. Si elimináramos la `key`, el productor repartiría los mensajes por turnos entre las 3 particiones. Esto haría que las temperaturas de un mismo camión se mezclaran en particiones distintas leídas a la vez por varios consumidores, perdiendo por completo la garantía de orden temporal por vehículo.
* **¿Qué papel desempeñaría una 4.ª instancia en `grupo-alertas-frio` manteniendo 3 particiones?**
  En Kafka, el nivel máximo de paralelismo dentro de un *Consumer Group* lo marca el número de particiones, ya que cada partición solo puede estar asignada a un consumidor del grupo al mismo tiempo. Si conectamos 4 consumidores a un topic de 3 particiones, 3 instancias trabajarán procesando 1 partición cada una y la 4.ª instancia se quedará inactiva en espera, sin recibir mensajes. Solo entraría en funcionamiento si alguno de los otros 3 consumidores se cayera, actuando como respaldo ante fallos.

### 3. Puente hacia Apache Spark: Configuración de `KAFKA_ADVERTISED_LISTENERS`
Para que nuestros scripts de Python en el equipo local (`localhost:9092`) y un contenedor de Apache Spark dentro de la misma red interna de Docker (`kafka:9092`) puedan conectarse a la vez sin conflictos de red, hay que configurar dos *listeners* separados en el `docker-compose.yml` (uno para el tráfico interno entre contenedores y otro para el acceso externo desde nuestra máquina):

```
KAFKA_LISTENERS: INTERNAL://:9092,EXTERNAL://:19092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9092
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
```

Con esta configuración, cuando Spark se conecte usando `kafka:9092` entrará por el *listener* `INTERNAL` dentro de la red Docker, mientras que nuestros scripts locales seguirán entrando por `localhost:9092`, mapeado al puerto `19092` del contenedor a través del *listener* `EXTERNAL`.

---

## Bibliografía

* [1] Apache Software Foundation, "Apache Kafka Documentation," *Apache Kafka*. [En línea]. Disponible: https://kafka.apache.org/documentation/
* [2] Apache Software Foundation, "HDFS Architecture Guide," *Apache Hadoop Documentation*. [En línea]. Disponible: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html