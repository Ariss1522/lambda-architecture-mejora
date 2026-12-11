"""
Pruebas de la Speed Layer en micro-lotes.

Comparan el procesamiento por lotes contra el algoritmo original
(mensaje por mensaje) para comprobar que el cambio no altera las
ventanas ni las predicciones, y verifican la escritura por lote.
"""
from collections import deque
from unittest.mock import MagicMock

import numpy as np
import pytest
from sklearn.ensemble import IsolationForest

import anomaly_detector as ad

W = ad.WINDOW_SIZE


def flujo_intercalado(pacientes=3, muestras=450, semilla=7):
    """Mensajes de varios pacientes intercalados, como llegan desde Kafka."""
    rng = np.random.default_rng(semilla)
    senales = {f"PACIENTE-{100 + i}": rng.normal(-0.3, 0.2, muestras) for i in range(pacientes)}
    mensajes = []
    for n in range(muestras):
        for pid, s in senales.items():
            mensajes.append({"patient_id": pid, "ecg_value": float(s[n]), "timestamp": f"t{n:05d}"})
    return mensajes


def algoritmo_original(modelo, mensajes):
    """Réplica del bucle original: una ventana y un predict por mensaje."""
    buffers = {}
    filas = []
    for data in mensajes:
        pid, val, ts = data["patient_id"], data["ecg_value"], data["timestamp"]
        buffers.setdefault(pid, deque(maxlen=W)).append(val)
        if len(buffers[pid]) == W:
            pred = modelo.predict(np.array(list(buffers[pid])).reshape(1, -1))
            filas.append((pid, ts, val, bool(pred[0] == -1)))
    return filas


@pytest.fixture(scope="module")
def modelo():
    rng = np.random.default_rng(42)
    X = rng.normal(-0.3, 0.2, (2000, W))
    X[::50] += rng.normal(0, 1.5, (40, W))  # algunas ventanas raras para tener anomalías
    return IsolationForest(contamination=0.05, random_state=42).fit(X)


def procesar_en_lotes(modelo, mensajes, tam_lote):
    estado = ad.SlidingWindows(W)
    filas = []
    for i in range(0, len(mensajes), tam_lote):
        ventanas, meta = estado.add_batch(mensajes[i:i + tam_lote])
        filas.extend(ad.evaluate_batch(modelo, ventanas, meta))
    return filas


@pytest.mark.parametrize("tam_lote", [1, 7, 100, 500, 5000])
def test_mismo_resultado_que_el_algoritmo_original(modelo, tam_lote):
    mensajes = flujo_intercalado()
    esperado = algoritmo_original(modelo, mensajes)
    obtenido = procesar_en_lotes(modelo, mensajes, tam_lote)
    assert obtenido == esperado
    assert any(f[3] for f in esperado), "el flujo de prueba debe contener anomalías"


def test_las_ventanas_no_mezclan_pacientes():
    estado = ad.SlidingWindows(3)
    mensajes = []
    for n in range(4):
        mensajes.append({"patient_id": "A", "ecg_value": float(n), "timestamp": n})
        mensajes.append({"patient_id": "B", "ecg_value": float(100 + n), "timestamp": n})
    ventanas, meta = estado.add_batch(mensajes)
    assert ventanas.tolist() == [[0, 1, 2], [100, 101, 102], [1, 2, 3], [101, 102, 103]]
    assert [m[0] for m in meta] == ["A", "B", "A", "B"]


def test_ventana_incompleta_no_genera_filas_y_se_conserva_entre_lotes():
    estado = ad.SlidingWindows(W)
    msgs = [{"patient_id": "P", "ecg_value": 0.1, "timestamp": i} for i in range(W - 1)]
    ventanas, meta = estado.add_batch(msgs)
    assert ventanas.shape == (0, W) and meta == []
    ventanas, meta = estado.add_batch([{"patient_id": "P", "ecg_value": 0.2, "timestamp": "ultimo"}])
    assert ventanas.shape == (1, W)
    assert meta == [("P", "ultimo", 0.2)]


def test_un_solo_predict_por_lote():
    estado = ad.SlidingWindows(W)
    modelo = MagicMock()
    modelo.predict.side_effect = lambda X: np.ones(len(X))
    mensajes = flujo_intercalado(pacientes=2, muestras=300)
    ventanas, meta = estado.add_batch(mensajes)
    ad.evaluate_batch(modelo, ventanas, meta)
    assert modelo.predict.call_count == 1
    assert modelo.predict.call_args[0][0].shape == (len(meta), W)


def test_lote_vacio_no_llama_al_modelo_ni_a_la_bd():
    modelo = MagicMock()
    db = MagicMock()
    filas = ad.process_batch(modelo, ad.SlidingWindows(W), db, [])
    assert filas == []
    modelo.predict.assert_not_called()
    db.save_anomalies_batch.assert_called_once_with([])


def _db_con_conexion_falsa():
    db = ad.DatabaseManager({})
    conn = MagicMock()
    conn.closed = 0
    db.conn = conn
    return db, conn


def test_guardado_por_lote_hace_un_solo_commit(monkeypatch):
    db, conn = _db_con_conexion_falsa()
    llamadas = []
    monkeypatch.setattr(ad, "execute_values", lambda cur, sql, rows, page_size: llamadas.append(len(rows)))
    filas = [("P", f"t{i}", 0.1, False) for i in range(250)]
    assert db.save_anomalies_batch(filas) == 250
    assert llamadas == [250]
    assert conn.commit.call_count == 1


def test_guardado_reintenta_una_vez_si_se_cae_la_conexion(monkeypatch):
    db, conn = _db_con_conexion_falsa()
    nueva = MagicMock()
    nueva.closed = 0
    monkeypatch.setattr(ad.psycopg2, "connect", lambda **kw: nueva)
    intentos = {"n": 0}

    def execute_values_falla_una_vez(cur, sql, rows, page_size):
        intentos["n"] += 1
        if intentos["n"] == 1:
            raise ad.psycopg2.OperationalError("server closed the connection")

    monkeypatch.setattr(ad, "execute_values", execute_values_falla_una_vez)
    assert db.save_anomalies_batch([("P", "t", 0.1, True)]) == 1
    assert intentos["n"] == 2
    nueva.commit.assert_called_once()


def test_guardado_vacio_no_toca_la_bd():
    db, conn = _db_con_conexion_falsa()
    assert db.save_anomalies_batch([]) == 0
    conn.cursor.assert_not_called()
