"""
Mide el rezago de la Speed Layer frente al sensor.

Cada INTERVALO segundos consulta cardiac_anomalies y reporta, por paciente:
- filas escritas en el intervalo (ritmo de procesamiento real),
- rezago = hora actual - timestamp de la última muestra guardada.

Si el rezago crece de forma sostenida, la Speed Layer no alcanza al flujo
de entrada y las alertas llegan cada vez más tarde.

Uso:
    python tools/medir_rezago.py --duracion 90 --intervalo 10 --salida evidencia/rezago.csv
"""
import argparse
import csv
import os
import time
from datetime import datetime

import psycopg2
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "medical_iot"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "admin"),
}

CONSULTA = """
    SELECT patient_id, COUNT(*) AS filas, MAX(timestamp) AS ultimo
    FROM cardiac_anomalies
    GROUP BY patient_id
    ORDER BY patient_id
"""


def leer_estado(cur):
    cur.execute(CONSULTA)
    return {pid: (filas, ultimo) for pid, filas, ultimo in cur.fetchall()}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--duracion", type=int, default=90)
    parser.add_argument("--intervalo", type=int, default=10)
    parser.add_argument("--salida", default=None)
    args = parser.parse_args()

    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()

    filas_csv = []
    previo = leer_estado(cur)
    inicio = time.time()
    print(f"{'t(s)':>5} {'paciente':<14} {'filas/s':>8} {'rezago(s)':>10}")
    while time.time() - inicio < args.duracion:
        time.sleep(args.intervalo)
        ahora = datetime.now()
        actual = leer_estado(cur)
        t = round(time.time() - inicio)
        for pid, (filas, ultimo) in actual.items():
            antes = previo.get(pid, (0, None))[0]
            ritmo = (filas - antes) / args.intervalo
            rezago = (ahora - ultimo).total_seconds() if ultimo else float("nan")
            print(f"{t:>5} {pid:<14} {ritmo:>8.1f} {rezago:>10.2f}")
            filas_csv.append({"t_s": t, "paciente": pid, "filas_por_s": round(ritmo, 1), "rezago_s": round(rezago, 2)})
        previo = actual

    if args.salida:
        os.makedirs(os.path.dirname(args.salida) or ".", exist_ok=True)
        with open(args.salida, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["t_s", "paciente", "filas_por_s", "rezago_s"])
            w.writeheader()
            w.writerows(filas_csv)
    conn.close()


if __name__ == "__main__":
    main()
