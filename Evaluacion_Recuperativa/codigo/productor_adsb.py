
import json
import os
from pathlib import Path
from kafka import KafkaProducer

BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = "aeronaves_scl_c4"

ARCHIVO = (
    Path(__file__).resolve().parent.parent
    / "datos" / "observaciones_scl.jsonl"
)

productor = KafkaProducer(
    bootstrap_servers=BROKER,
    key_serializer=lambda clave: clave.encode("utf-8"),
    value_serializer=lambda valor: json.dumps(
        valor, ensure_ascii=False
    ).encode("utf-8"),
    acks="all"
)

total = 0

try:
    with ARCHIVO.open("r", encoding="utf-8") as archivo:
        for linea in archivo:
            if not linea.strip():
                continue

            observacion = json.loads(linea)
            hex_id = observacion.get("hex")

            if not isinstance(hex_id, str) or not hex_id.strip():
                raise ValueError("Observacion sin hex valido")

            confirmacion = productor.send(
                TOPICO,
                key=hex_id,
                value=observacion
            ).get(timeout=30)

            total += 1
            print(
                "Publicado:", total,
                "| hex:", hex_id,
                "| particion:", confirmacion.partition,
                "| offset:", confirmacion.offset,
                flush=True
            )
finally:
    productor.flush()
    productor.close()

print("Total publicado:", total)

