"""
Lanza varios sensores simulados en paralelo, uno por paciente.

Reproduce el escenario de varios kioscos LifeStation enviando ECG al mismo
tiempo. Cada sensor emite ~100 muestras por segundo.

Uso:
    python tools/sensores_multiples.py --pacientes 3
"""
import argparse
import multiprocessing as mp
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data_sources"))

from sensor_simulador import run_sensor  # noqa: E402


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pacientes", type=int, default=3)
    parser.add_argument("--primero", type=int, default=100)
    args = parser.parse_args()

    procesos = []
    for i in range(args.pacientes):
        pid = f"PACIENTE-{args.primero + i}"
        p = mp.Process(target=run_sensor, args=(pid,), daemon=True)
        p.start()
        procesos.append(p)
    try:
        for p in procesos:
            p.join()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
