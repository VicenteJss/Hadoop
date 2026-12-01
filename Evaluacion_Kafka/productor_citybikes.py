import json
import os
import time
import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_barcelona")
CICLOS = int(os.getenv("CICLOS", "3"))
INTERVALO_SEG = int(os.getenv("INTERVALO_SEG", "20"))


def consultar_y_publicar(productor, ciclo):
    respuesta = requests.get(URL, timeout=20)
    respuesta.raise_for_status()
    payload = respuesta.json()
    estaciones = (payload.get("data") or {}).get("stations") or []
    print(f"\n[Ciclo {ciclo}/{CICLOS}] Estaciones obtenidas desde Citybikes: {len(estaciones)}")

    publicados = 0
    for est in estaciones:
        station_id = est.get("station_id")
        bicis = est.get("num_bikes_available")
        anclajes = est.get("num_docks_available")
        last_reported = est.get("last_reported")

        if station_id is None or bicis is None or anclajes is None:
            continue

        registro = {
            "station_id": str(station_id),
            "num_bikes_available": int(bicis),
            "num_docks_available": int(anclajes),
            "last_reported": int(last_reported) if last_reported is not None else 0
        }

        futuro = productor.send(TOPICO, key=registro["station_id"], value=registro)
        if publicados < 5 or publicados % 100 == 0:
            meta = futuro.get(timeout=20)
            print(
                f"  station_id={registro['station_id']} | "
                f"bicis={registro['num_bikes_available']} | "
                f"libres={registro['num_docks_available']} | "
                f"particion={meta.partition} | offset={meta.offset}"
            )
        publicados += 1

    productor.flush()
    print(f"[Ciclo {ciclo}/{CICLOS}] Total mensajes publicados en '{TOPICO}': {publicados}")


def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all"
    )
    try:
        for ciclo in range(1, CICLOS + 1):
            consultar_y_publicar(productor, ciclo)
            if ciclo < CICLOS:
                print(f"Esperando {INTERVALO_SEG}s para la siguiente consulta periódica...")
                time.sleep(INTERVALO_SEG)
    finally:
        productor.close()
    print("\nIngesta periódica finalizada correctamente.")


if __name__ == "__main__":
    main()
