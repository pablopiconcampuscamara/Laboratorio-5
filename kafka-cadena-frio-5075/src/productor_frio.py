import json
import time
from kafka import KafkaProducer
from datetime import datetime
from datetime import timezone


BROKER = "localhost:9092"
TOPIC = "telemetria-frio"

producer = KafkaProducer(
    bootstrap_servers=BROKER,
    acks="all",  # Espera confirmacion de todas las replicas antes de considerar enviado el mensaje
    key_serializer=lambda key: key.encode("utf-8"),  # Convierte la clave de texto a bytes
    value_serializer=lambda event: json.dumps(event, ensure_ascii=False).encode("utf-8"),   # Convierte el texto JSON a bytes antes de enviarlo a Kafka
)

VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]

LECTURAS_POR_VEHICULO = 15

ANOMALIAS_POR_VEHICULO = {  # Frecuencia de anomalias que encontraremos en el output
    "CAM-01": [2, 9],
    "CAM-02": [4, 11],
    "CAM-03": [6, 13],
    "CAM-04": [1, 8],
}

def crear_evento(vehiculo, lectura):
    es_anomalia = lectura in ANOMALIAS_POR_VEHICULO[vehiculo]

    if es_anomalia:
        temperatura = -16.5
    else:
        temperatura = -19.4

    return {
        "vehiculo": vehiculo,
        "temp_c": temperatura,
        "lat": 37.3891,
        "lon": -5.9845,
        "timestamp_iso": datetime.now(timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z"),
    }

total_eventos = LECTURAS_POR_VEHICULO * len(VEHICULOS)
mensajes_enviados = 0
anomalias_emitidas = 0
contador = 1
try:
    for lectura in range(LECTURAS_POR_VEHICULO):
        print(f"--- Tira de eventos {contador} ---")
        for vehiculo in VEHICULOS:
            evento = crear_evento(vehiculo, lectura)

            metadata = producer.send(
                TOPIC,
                key=vehiculo,
                value=evento,
            ).get(timeout=10)

            if evento["temp_c"] > -18.0:
                anomalias_emitidas += 1

            estado = "ANOMALIA" if evento["temp_c"] > -18.0 else "normal"
            print(
                f"{vehiculo} | {evento['temp_c']:.1f} C | {estado} | "
                f"particion={metadata.partition} | offset={metadata.offset}"
            )

            mensajes_enviados += 1
            if mensajes_enviados < total_eventos:
                time.sleep(0.5)
        contador += 1
        
    producer.flush()
finally:
    producer.close()

print(f"Total de anomalías emitidas: {anomalias_emitidas}")