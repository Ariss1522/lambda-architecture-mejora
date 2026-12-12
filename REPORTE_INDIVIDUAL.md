# Reporte individual: mejora a la arquitectura Lambda

**Alumna:** Ariana Lisette Acuña Ramírez
**Matrícula:** 20207601
**Materia:** Arquitectura de Software, 6.º D
**Equipo:** Live Station
**Sistema base:** Medical IoT: Arquitectura Lambda Pura (`jrruiz68/lambda-architecture`)
**Mejora:** Speed Layer en micro-lotes (inferencia vectorizada y escritura por lote)
**Repositorio de la mejora:** https://github.com/Ariss1522/lambda-architecture-mejora
**Rama:** `mejora/speed-layer-microlotes`
**Versión del cambio:** `7f45ecc` (código) y `6913e15` (pruebas, herramientas y documentación)

---

## 1. Aportación personal

Toda la mejora descrita en este reporte es trabajo individual:

- Reproduje el rezago de la Speed Layer cuando varios pacientes envían ECG al mismo tiempo y medí su causa.
- Modifiqué `streaming/anomaly_detector.py` para que procese el stream en micro-lotes.
- Escribí 12 pruebas automáticas en `tests/test_speed_microlotes.py`.
- Agregué tres herramientas en `tools/` para lanzar varios sensores, medir el rezago y comparar el costo de la inferencia.
- Fijé en `requirements.txt` las versiones que encontré compatibles durante la puesta en marcha.
- Documenté la configuración en el `README.md` y guardé la evidencia en `docs/mejora-microlotes/`.

## 2. Puesta en marcha

### 2.1 Entorno

| Elemento | Versión |
| :--- | :--- |
| Sistema operativo | Ubuntu 24.04.5 LTS |
| Python | 3.12.3 (entorno virtual) |
| Docker / Compose | 29.9.3 / v5.7.1 |
| Kafka y Zookeeper | `confluentinc/cp-kafka:7.4.0`, `cp-zookeeper:7.4.0` |
| PostgreSQL | `postgres:15` |
| Grafana | `grafana/grafana:10.0.0` |
| MLflow | 2.22.5 (servidor local en el puerto 5001) |
| Librerías clave | pandas 2.3.3, scikit-learn 1.10.0, wfdb 4.1.2, kafka-python-ng 2.2.2, SQLAlchemy 2.0.59 |

El componente que modifiqué es la **Speed Layer** (`streaming/anomaly_detector.py`). Las demás capas quedaron sin cambios.

### 2.2 Arranque y resultado

1. `docker compose up -d` levantó Kafka, Zookeeper, PostgreSQL y Grafana. `init-kafka` creó los topics `ecg_raw` y `vital_signs`.
2. La imagen `ghcr.io/mlflow/mlflow:latest` no se pudo descargar en mi red. Levanté el servidor de MLflow desde el entorno virtual con el mismo puerto (5001), el mismo backend (`sqlite:///batch/mlflow.db`) y la misma carpeta de artefactos (`batch/mlruns`).
3. Al entrenar aparecieron tres incompatibilidades de versiones, que resolví y fijé en `requirements.txt`:

| Síntoma | Causa | Ajuste |
| :--- | :--- | :--- |
| `TypeError ... ArrowStringArray` al importar `wfdb` | pandas 3 cambió el tipo de las columnas de texto y `wfdb 4.1.2` no lo admite | `pandas>=2.0,<3.0` |
| `UntrustedTypesFoundException: sklearn.tree._tree.Tree` al registrar el modelo | mlflow 3 serializa con skops y rechaza los árboles del Isolation Forest | `mlflow>=2.10,<3.0` |
| `ImportError: FallbackAsyncAdaptedQueuePool` al iniciar MLflow | mlflow 2.x no es compatible con SQLAlchemy 2.1 | `sqlalchemy>=2.0,<2.1` |

4. Con esos ajustes, `batch/train_model.py` entrenó con 6,500 ventanas y registró `model_ecg` versión 1. El detector, el Data Lake, el scheduler, la API y Grafana funcionaron con un sensor.

## 3. Diagnóstico

### 3.1 Problema reproducible

El README indica que el sensor puede escalar a varios pacientes ejecutando varias instancias en paralelo. Lancé tres sensores (`tools/sensores_multiples.py --pacientes 3`), unas 290 muestras por segundo en total, y medí con `tools/medir_rezago.py` la diferencia entre la hora actual y la última muestra guardada por la Speed Layer:

| Tiempo (s) | Filas guardadas por segundo (por paciente) | Rezago (s) |
| ---: | ---: | ---: |
| 10 | 42.3 | 7.47 |
| 50 | 45.2 | 29.05 |
| 100 | 44.1 | 56.25 |

El detector solo procesaba unas 133 muestras por segundo de las 290 que llegaban. El rezago crecía medio segundo por cada segundo de prueba y no se recuperaba (`docs/mejora-microlotes/m1_antes_rezago.png`).

### 3.2 Causa en el código

En la versión original, el bucle `for message in consumer` hace dos operaciones costosas por cada muestra:

```python
prediction = model.predict(input_data)           # una ventana a la vez
db.save_anomaly(p_id, ts, val, is_anomaly)      # INSERT + commit por fila
```

Con `tools/bench_inferencia.py` medí el costo de la inferencia:

| Operación | Tiempo | Capacidad |
| :--- | ---: | ---: |
| `predict` de 1 ventana | 5.69 ms | ~176 muestras/s |
| `predict` de 500 ventanas juntas | 7.21 ms | ~69,000 muestras/s |

Isolation Forest recorre 100 árboles en cada llamada, así que el costo fijo domina cuando se evalúa una sola ventana. A eso se suma un `INSERT` y un `commit` por fila (unos 0.4 ms cada uno). Por eso un solo detector apenas alcanza para un paciente a 100 Hz.

### 3.3 Efecto en el flujo y en los usuarios

- Las alertas de arritmia llegan cada vez más tarde. A los 100 s de prueba, una anomalía se registraba casi un minuto después de ocurrir, lo que contradice el propósito de la Speed Layer.
- `GET /unified/{patient_id}` y el panel de Grafana muestran datos viejos como si fueran recientes.
- Los mensajes pendientes se acumulan en memoria del consumidor y en Kafka.
- En el contexto de LifeStation, donde varios kioscos envían lecturas al mismo tiempo, el problema aparece desde el segundo paciente.

## 4. Solución

### 4.1 Cambio realizado

La Speed Layer ahora procesa el stream en **micro-lotes**:

1. `consumer.poll(timeout_ms=SPEED_POLL_MS, max_records=SPEED_MAX_BATCH)` lee hasta 500 mensajes a la vez.
2. `SlidingWindows.add_batch()` actualiza la ventana deslizante de cada paciente en el orden de llegada y arma una matriz con todas las ventanas completas del lote.
3. `evaluate_batch()` llama a `model.predict()` **una sola vez** con esa matriz.
4. `DatabaseManager.save_anomalies_batch()` guarda todas las filas con `execute_values` y **un solo commit**. Si la conexión falla, reconecta y reintenta una vez.

La relación con la causa es directa: el costo fijo de `predict` y del `commit` se paga una vez por lote y no una vez por muestra.

### 4.2 Responsabilidades e interfaces afectadas

| Elemento | Antes | Después |
| :--- | :--- | :--- |
| `run_anomaly_detector()` | Iteraba mensaje por mensaje | Llama a `poll()` y delega en `process_batch()` |
| Ventanas por paciente | Diccionario de `deque` dentro del bucle | Clase `SlidingWindows`, que se puede probar por separado |
| Inferencia | `predict` de forma `(1, 100)` | `evaluate_batch()` con forma `(n, 100)` |
| Escritura | `save_anomaly()` por fila | `save_anomalies_batch()` por lote |
| Configuración | Sin parámetros | `SPEED_MAX_BATCH` y `SPEED_POLL_MS` en `.env` |

No cambian el topic de entrada, el esquema de `cardiac_anomalies`, el modelo ni la API. La Batch Layer y la Serving Layer siguen leyendo las mismas tablas.

### 4.3 Justificación y límites

- Elegí micro-lotes en lugar de lanzar varios detectores porque el topic tiene una sola partición y el consumidor no usa `group_id`. Varios detectores leerían los mismos mensajes y duplicarían filas.
- El resultado por muestra es idéntico al original. Las pruebas lo comparan fila por fila.
- **Latencia:** cuando el flujo es lento, `poll()` espera hasta 200 ms antes de procesar. Con carga normal la espera es menor porque `poll()` regresa en cuanto hay mensajes. Se puede bajar `SPEED_POLL_MS` si se requiere menos latencia.
- **Orden:** el orden por paciente se conserva porque el topic tiene una partición. Con varias particiones, el sensor tendría que enviar `patient_id` como clave del mensaje.
- **Fallas de la base de datos:** si los dos intentos fallan, se pierde ese lote en la Speed Layer, igual que antes se perdía cada fila. El Data Lake conserva los datos crudos para la Batch Layer.
- La Speed Layer sigue usando `auto_offset_reset='latest'` sin `group_id`. Al reiniciarse no procesa lo que llegó mientras estuvo detenida. Lo dejé así porque es el comportamiento esperado de esa capa.

## 5. Validación

### 5.1 Pruebas automáticas

`python -m pytest tests -v` ejecuta 12 pruebas y todas pasan (`docs/mejora-microlotes/m5_pytest.png`):

| Prueba | Qué comprueba |
| :--- | :--- |
| `test_mismo_resultado_que_el_algoritmo_original` (5 casos) | Con tres pacientes intercalados y lotes de 1, 7, 100, 500 y 5,000 mensajes, las filas y predicciones son idénticas a las del bucle original |
| `test_las_ventanas_no_mezclan_pacientes` | Cada paciente tiene su propia ventana |
| `test_ventana_incompleta_no_genera_filas_y_se_conserva_entre_lotes` | Las primeras 99 muestras no generan filas y la ventana continúa en el siguiente lote |
| `test_un_solo_predict_por_lote` | El modelo se llama una vez por lote con forma `(n, 100)` |
| `test_lote_vacio_no_llama_al_modelo_ni_a_la_bd` | Un `poll()` sin datos no hace trabajo |
| `test_guardado_por_lote_hace_un_solo_commit` | 250 filas se guardan con un `INSERT` y un `commit` |
| `test_guardado_reintenta_una_vez_si_se_cae_la_conexion` | Si la conexión se cae, se reconecta y el lote se guarda |
| `test_guardado_vacio_no_toca_la_bd` | Un lote vacío no abre cursor |

### 5.2 Prueba con el sistema completo

Repetí la misma prueba con Kafka, PostgreSQL, MLflow y tres sensores reales:

| Escenario | Esperado | Antes | Después |
| :--- | :--- | :--- | :--- |
| 3 pacientes, 100 s | Rezago estable, menor a 1 s | Rezago creciente hasta 56.25 s; ~44 filas/s por paciente | Rezago entre 0.01 y 0.03 s; ~96.7 filas/s por paciente |
| 10 pacientes, 60 s | Rezago estable | No probado (ya fallaba con 3) | Rezago de 0.02 s; ~95.7 filas/s por paciente |
| 1 paciente, API | `/unified/PACIENTE-100` con historial y alertas | Funcionaba | Funciona: 1 día en Batch y 20 alertas del día en Speed |

![Rezago antes y después](docs/mejora-microlotes/grafica_rezago.png)

Las mediciones completas están en `docs/mejora-microlotes/rezago_*.csv` y las capturas en `m1_antes_rezago.png`, `m3_despues_rezago.png` y `m4_estres10.png`. Después del cambio, el detector siguió reportando anomalías en consola (`m2_speed_nueva.png`).

### 5.3 Casos reales, simulados y pendientes

| Tipo | Casos |
| :--- | :--- |
| Reales | Rezago con 3 y 10 sensores contra Kafka y PostgreSQL; benchmark de inferencia con el modelo registrado en MLflow; consulta de la API después del cambio |
| Simulados | Las 12 pruebas unitarias usan un Isolation Forest entrenado con datos sintéticos y una conexión de base de datos simulada |
| Pendientes | Probar en Windows con Docker Desktop; probar un topic con varias particiones; medir la latencia de punta a punta con un flujo lento para ajustar `SPEED_POLL_MS` |

## 6. Trazabilidad en Git

Rama `mejora/speed-layer-microlotes`, creada sobre `a2ca335` del repositorio base. La rama `main` del repositorio apunta al mismo último commit:

| Commit | Descripción |
| :--- | :--- |
| `98e3204` | Herramientas para lanzar varios sensores y medir el rezago |
| `7f45ecc` | Speed Layer en micro-lotes |
| `d46ef9a` | Pruebas de equivalencia y de escritura por lote |
| `02399ac` | Versiones compatibles en `requirements.txt` y pytest |
| `4261efe` | Benchmark de inferencia |
| `6913e15` | Documentación en el README |

Historial público: https://github.com/Ariss1522/lambda-architecture-mejora/commits/mejora/speed-layer-microlotes

## 7. Cómo reproducir

```bash
cp .env.example .env            # usuario y contraseña de PostgreSQL: admin / admin
py -3.12 -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker-compose up -d
python batch/train_model.py
python streaming/anomaly_detector.py
python tools/sensores_multiples.py --pacientes 3
python tools/medir_rezago.py --duracion 100
python -m pytest tests -v
```
