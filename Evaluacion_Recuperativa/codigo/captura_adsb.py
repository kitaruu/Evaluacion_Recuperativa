
import json
import time
from pathlib import Path

import requests

URL = "https://api.adsb.lol/v2/point/-33.393/-70.785/150"

BASE = Path(__file__).resolve().parent.parent
SALIDA = BASE / "datos" / "observaciones_scl.jsonl"

campos = ["hex", "flight", "alt_baro", "gs", "lat", "lon"]
total_observaciones = 0

with SALIDA.open("w", encoding="utf-8") as archivo:
    for numero in range(1, 31):
        try:
            respuesta = requests.get(URL, timeout=20)
            respuesta.raise_for_status()
            datos = respuesta.json()

            aeronaves = datos.get("ac", [])
            marca_temporal = datos.get("now")

            if not isinstance(aeronaves, list) or marca_temporal is None:
                raise ValueError("Respuesta sin estructura esperada")

            for aeronave in aeronaves:
                registro = {
                    campo: aeronave.get(campo) for campo in campos
                }
                registro["now"] = marca_temporal

                archivo.write(
                    json.dumps(registro, ensure_ascii=False) + "\n"
                )
                total_observaciones += 1

            archivo.flush()

            print(
                "Consulta:", numero,
                "| Aeronaves:", len(aeronaves),
                "| Total:", total_observaciones,
                "| now:", marca_temporal,
                flush=True
            )

        except (requests.RequestException, ValueError) as error:
            print("Error en consulta", numero, ":", error, flush=True)

        if numero < 30:
            time.sleep(10)

print("Consultas realizadas: 30")
print("Total de observaciones:", total_observaciones)
print("Archivo:", SALIDA)

