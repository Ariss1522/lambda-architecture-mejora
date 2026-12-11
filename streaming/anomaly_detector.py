"""
=========================================================
SPEED LAYER: DETECTOR DE ANOMALÍAS EN TIEMPO REAL
=========================================================
Este módulo implementa la Speed Layer de la Arquitectura Lambda.

- Consume datos en tiempo real desde Kafka.
- Utiliza un modelo de Machine Learning (Isolation Forest) desde MLflow.
- Implementa una VENTANA DESLIZANTE para análisis continuo.
- Provee inmediatez en la detección de eventos críticos.
- Procesa el stream en MICRO-LOTES: lee varios mensajes de Kafka a la vez,
  evalúa todas sus ventanas con una sola llamada a model.predict() y las
  guarda con un solo INSERT y un solo commit. Así el detector sostiene
  varios pacientes simultáneos sin acumular rezago.
"""

import json
import os
import time
import pandas as pd
import numpy as np
import mlflow
import mlflow.sklearn
from mlflow.tracking import MlflowClient
import psycopg2
from kafka import KafkaConsumer
from collections import deque
from psycopg2.extras import execute_values
from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv()

# --- CONFIGURACIÓN ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_INPUT = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
MLFLOW_URI = os.getenv("MLFLOW_URI", "http://localhost:5001")
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "medical_iot"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "admin")
}

# Parámetros del modelo
WINDOW_SIZE = 100  # Debe coincidir con el entrenamiento en batch/train_model.py

# Parámetros de micro-lotes
# SPEED_MAX_BATCH: máximo de mensajes que se leen y evalúan juntos.
# SPEED_POLL_MS: espera máxima de poll() cuando no hay mensajes. Acota la
# latencia extra que agrega el micro-lote cuando el flujo es lento.
SPEED_MAX_BATCH = int(os.getenv("SPEED_MAX_BATCH", "500"))
SPEED_POLL_MS = int(os.getenv("SPEED_POLL_MS", "200"))

# --- GESTIÓN DE MODELO ---
def load_latest_model():
    print(f"[SPEED LAYER] Conectando a MLflow en {MLFLOW_URI}...")
    mlflow.set_tracking_uri(MLFLOW_URI)
    model_name = "model_ecg"
    
    try:
        client = MlflowClient(tracking_uri=MLFLOW_URI)
        # Buscar dinámicamente la versión más reciente del modelo registrado
        registered_versions = client.get_latest_versions(model_name)
        
        if registered_versions:
            highest_version = max(int(v.version) for v in registered_versions)
            model_uri = f"models:/{model_name}/{highest_version}"
            print(f"Detectada versión más reciente en MLflow: v{highest_version}")
        else:
            model_uri = f"models:/{model_name}/latest"
            
        model = mlflow.sklearn.load_model(model_uri)
        print(f"✅ Modelo '{model_name}' cargado exitosamente desde MLflow ({model_uri}).")
        return model
        
    except Exception as e:
        # Fallback a versión 1 si get_latest_versions falla pero el artefacto existe
        try:
            fallback_uri = f"models:/{model_name}/1"
            model = mlflow.sklearn.load_model(fallback_uri)
            print(f"✅ Modelo '{model_name}' (v1) cargado mediante fallback directo.")
            return model
        except Exception:
            pass
            
        print(f"⚠️ No se pudo cargar el modelo desde MLflow: {e}")
        print("Falla crítica: Asegúrate de haber ejecutado el entrenamiento primero (batch/train_model.py).")
        return None

# --- GESTIÓN DE BASE DE DATOS OPTIMIZADA ---
class DatabaseManager:
    """Gestiona una conexión persistente reutilizable a PostgreSQL con auto-reconexión"""
    def __init__(self, config):
        self.config = config
        self.conn = None

    def get_connection(self):
        if self.conn is None or self.conn.closed != 0:
            self.conn = psycopg2.connect(**self.config)
        return self.conn

    def init_table(self):
        try:
            conn = self.get_connection()
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS cardiac_anomalies (
                        id SERIAL PRIMARY KEY,
                        patient_id VARCHAR(50),
                        timestamp TIMESTAMP,
                        ecg_value FLOAT,
                        is_anomaly BOOLEAN
                    );
                """)
            conn.commit()
            print("✅ Tabla 'cardiac_anomalies' verificada/inicializada en PostgreSQL.")
        except Exception as e:
            print(f"⚠️ Advertencia al inicializar tabla en DB: {e}")

    def save_anomaly(self, patient_id, timestamp, ecg_value, is_anomaly):
        try:
            conn = self.get_connection()
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)
                    VALUES (%s, %s, %s, %s)
                """, (patient_id, timestamp, ecg_value, is_anomaly))
            conn.commit()
        except Exception as e:
            print(f"Error guardando en DB: {e}")
            # Resetear la conexión si se interrumpió el socket TCP
            if self.conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None

    def save_anomalies_batch(self, rows):
        """
        Guarda un micro-lote completo con un solo INSERT y un solo commit.

        rows: lista de tuplas (patient_id, timestamp, ecg_value, is_anomaly).
        Si la conexión se cae, se reconecta y se reintenta una vez para no
        perder el lote. Devuelve el número de filas guardadas.
        """
        if not rows:
            return 0
        for intento in (1, 2):
            try:
                conn = self.get_connection()
                with conn.cursor() as cur:
                    execute_values(
                        cur,
                        "INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly) VALUES %s",
                        rows,
                        page_size=len(rows),
                    )
                conn.commit()
                return len(rows)
            except Exception as e:
                print(f"Error guardando lote de {len(rows)} filas en DB (intento {intento}): {e}")
                if self.conn:
                    try:
                        self.conn.close()
                    except Exception:
                        pass
                    self.conn = None
        return 0

    def close(self):
        if self.conn and not self.conn.closed:
            try:
                self.conn.close()
            except Exception:
                pass

# --- VENTANAS DESLIZANTES POR PACIENTE ---
class SlidingWindows:
    """
    Mantiene una ventana deslizante independiente por paciente.

    add_batch() recibe los mensajes de un micro-lote en el orden de llegada
    y devuelve una fila por cada mensaje cuya ventana ya está completa, con
    el mismo contenido que tendría si se procesara mensaje por mensaje.
    """
    def __init__(self, window_size=WINDOW_SIZE):
        self.window_size = window_size
        self.buffers = {}

    def add_batch(self, messages):
        windows = []
        meta = []
        for data in messages:
            p_id = data['patient_id']
            val = data['ecg_value']
            buf = self.buffers.get(p_id)
            if buf is None:
                buf = deque(maxlen=self.window_size)
                self.buffers[p_id] = buf
            buf.append(val)
            if len(buf) == self.window_size:
                windows.append(list(buf))
                meta.append((p_id, data['timestamp'], val))
        if not windows:
            return np.empty((0, self.window_size)), []
        return np.asarray(windows, dtype=float), meta


def evaluate_batch(model, windows, meta):
    """
    Evalúa todas las ventanas del micro-lote con una sola llamada al modelo.
    Isolation Forest devuelve -1 para anomalía y 1 para normal.
    Devuelve filas listas para guardar: (patient_id, timestamp, ecg_value, is_anomaly).
    """
    if len(meta) == 0:
        return []
    predictions = model.predict(windows)
    return [
        (p_id, ts, val, bool(pred == -1))
        for (p_id, ts, val), pred in zip(meta, predictions)
    ]


def process_batch(model, windows_state, db, messages):
    """Ventanas -> inferencia vectorizada -> alertas -> escritura por lote."""
    windows, meta = windows_state.add_batch(messages)
    rows = evaluate_batch(model, windows, meta)
    for p_id, ts, val, is_anomaly in rows:
        if is_anomaly:
            print(f"🚨 ANOMALÍA DETECTADA | Paciente: {p_id} | Valor: {val:.4f}")
    db.save_anomalies_batch(rows)
    return rows


# --- PROCESAMIENTO STREAMING ---
def run_anomaly_detector():
    model = load_latest_model()
    if not model:
        return

    # Inicializar gestor persistente de DB y crear tabla si no existe
    db = DatabaseManager(DB_CONFIG)
    db.init_table()

    print(f"[SPEED LAYER] Escuchando stream en {TOPIC_INPUT} "
          f"(micro-lotes de hasta {SPEED_MAX_BATCH} mensajes, poll {SPEED_POLL_MS} ms)...")

    try:
        consumer = KafkaConsumer(
            TOPIC_INPUT,
            bootstrap_servers=[KAFKA_BROKER],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',  # En la Speed Layer nos interesa lo más reciente
            max_poll_records=SPEED_MAX_BATCH
        )
    except Exception as e:
        print(f"❌ Error conectando a Kafka: {e}")
        db.close()
        return

    # Ventanas deslizantes por paciente (permite escalar a múltiples sensores)
    windows_state = SlidingWindows(WINDOW_SIZE)

    try:
        while True:
            polled = consumer.poll(timeout_ms=SPEED_POLL_MS, max_records=SPEED_MAX_BATCH)
            if not polled:
                continue
            # Una sola partición en el topic: se conserva el orden de llegada
            messages = [record.value for records in polled.values() for record in records]
            process_batch(model, windows_state, db, messages)
    except KeyboardInterrupt:
        print("\n[SPEED LAYER] Deteniendo detector...")
    finally:
        try:
            consumer.close()
        except Exception:
            pass
        db.close()

if __name__ == "__main__":
    run_anomaly_detector()