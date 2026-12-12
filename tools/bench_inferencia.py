"""
Compara el costo de evaluar ventanas una por una contra un micro-lote.

Carga el modelo registrado en MLflow y mide:
- model.predict() con 1 ventana (como el bucle original, una vez por muestra),
- model.predict() con N ventanas juntas (como el micro-lote).

Uso:
    python tools/bench_inferencia.py --lote 500
"""
import argparse
import os
import time

import mlflow
import mlflow.sklearn
import numpy as np
from dotenv import load_dotenv

load_dotenv()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lote", type=int, default=500)
    parser.add_argument("--repeticiones", type=int, default=300)
    args = parser.parse_args()

    mlflow.set_tracking_uri(os.getenv("MLFLOW_URI", "http://localhost:5001"))
    modelo = mlflow.sklearn.load_model("models:/model_ecg/1")
    rng = np.random.default_rng(0)

    una = rng.normal(-0.3, 0.2, (1, 100))
    t = time.perf_counter()
    for _ in range(args.repeticiones):
        modelo.predict(una)
    ms_una = (time.perf_counter() - t) / args.repeticiones * 1000

    lote = rng.normal(-0.3, 0.2, (args.lote, 100))
    t = time.perf_counter()
    for _ in range(20):
        modelo.predict(lote)
    ms_lote = (time.perf_counter() - t) / 20 * 1000

    print(f"predict de 1 ventana:            {ms_una:8.2f} ms  -> capacidad ~{1000 / ms_una:8.0f} muestras/s")
    print(f"predict de {args.lote} ventanas juntas: {ms_lote:8.2f} ms  -> capacidad ~{args.lote * 1000 / ms_lote:8.0f} muestras/s")
    print(f"costo por ventana en el lote:    {ms_lote / args.lote:8.3f} ms")


if __name__ == "__main__":
    main()
