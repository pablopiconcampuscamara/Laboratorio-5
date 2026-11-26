import json
from pathlib import Path
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition


BROKER = "localhost:9092"
TOPIC = "telemetria-frio"
GROUP_ID = "grupo-alertas-frio"

RUTA_ALERTAS = (
    Path(__file__).resolve().parent.parent
    / "Evidencias"
    / "alertas_detectadas.log"
)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BROKER,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda key: key.decode("utf-8"),
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

try:
    for mensaje in consumer:
        evento = mensaje.value
        vehiculo = mensaje.key
        temperatura = evento["temp_c"]

        print(
            f"particion={mensaje.partition} | offset={mensaje.offset} | "
            f"vehiculo={vehiculo} | temp={temperatura:.1f} C"
        )

        if temperatura > -18.0:
            print(f"!!! ALERTA DE CADENA DE FRIO: {vehiculo}, {temperatura:.1f} C !!!")

            registro = {
                "vehiculo": vehiculo,
                "temp_c": temperatura,
                "lat": evento["lat"],
                "lon": evento["lon"],
                "timestamp_iso": evento["timestamp_iso"],
                "partition": mensaje.partition,
                "offset": mensaje.offset,
            }

            with RUTA_ALERTAS.open("a", encoding="utf-8") as archivo:
                archivo.write(json.dumps(registro, ensure_ascii=False) + "\n")
                archivo.flush()

        particion = TopicPartition(mensaje.topic, mensaje.partition)
        siguiente_offset = OffsetAndMetadata(mensaje.offset + 1, "")
        consumer.commit({particion: siguiente_offset})
finally:
    consumer.close()