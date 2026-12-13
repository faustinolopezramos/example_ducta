# detect_fraud — detección de fraude en tarjetas de crédito

Pipeline Ducta de punta a punta sobre `creditcard.csv` (284 807 transacciones, de las cuales
492 son fraude, un 0,17 %):

```
creditcard.csv ──► bronze ──► silver ──► gold ──► modelo XGBoost (registrado)
                   aterriza   limpia y    features   entrena con el pasado,
                   sin cambiar valida                evalúa con el futuro
```

| Capa | Pipeline | Qué hace | Resultado en la última ejecución |
|---|---|---|---|
| **Bronze** | `bronze.ingestion` | Copia fiel del CSV + `_ingested_at`. Sin limpieza. | 284 807 filas |
| **Silver** | `silver.clean` | Quita duplicados exactos, nulos y valores imposibles. | 283 726 filas (1 081 duplicados, 19 de ellos fraude: 492 → 473 casos) |
| **Gold** | `gold.features` | Features por fila: hora relativa, indicador nocturno, log del monto, V1..V28. | 283 726 filas |
| **Modelo** | `ml.fraud_detection` | XGBoost con split temporal 60/20/20, baseline y puerta de calidad. | ver abajo |

## Resultados

| Métrica | Validación | Test (evaluado una vez) |
|---|---|---|
| PR AUC (clase fraude) | 0,791 | **0,791** (IC 95 %: 0,70–0,89) |
| ROC AUC | 0,978 | 0,976 |
| Precisión con umbral 0,5 | — | 0,875 |
| Recall con umbral 0,5 | — | 0,757 |
| Casos de fraude en el tramo | 57 | 74 |

**Contra qué se compara.** Hay dos referencias, y la segunda es la que importa:

| Referencia | PR AUC en validación |
|---|---|
| Predecir siempre la proporción de fraude (`DummyClassifier`) | 0,001 |
| Regresión logística balanceada, con las mismas features | 0,756 |
| **XGBoost** | **0,791** |

El baseline de 0,001 lo supera casi cualquier modelo; la regresión logística dice lo que el
modelo gana de verdad sobre uno simple: unas 0,035 de PR AUC. El modelo se registra solo si
supera el baseline en al menos 0,10, **supera a la regresión logística**, y tiene ROC AUC ≥ 0,90
en validación (`src/ml.py`).

**Cuántos decimales creer.** Con 57 y 74 casos de fraude, el PR AUC se mueve mucho entre
remuestreos: el intervalo bootstrap (300 remuestreos estratificados) del test es 0,70–0,89.
Tampoco son idénticos entre entornos: las cifras de arriba son de PySpark 4.2, scikit-learn 1.10
y XGBoost 3.4.1; con PySpark 3.5 y scikit-learn 1.9 el test dio 0,795 de PR AUC y 0,969 de ROC
AUC, dentro de ese intervalo. Las ejecuciones son repetibles *dentro de un mismo entorno* (dos
ejecuciones seguidas dan las mismas métricas, y la segunda no vuelve a registrar el modelo:
"not registered again"), no entre versiones de las librerías.

## Decisiones de diseño

- **Split temporal, no aleatorio.** Entrenar con transacciones posteriores a las de
  evaluación daría métricas optimistas. El split declarado está en
  `pipelines/ml.fraud_detection.yaml`.
- **PR AUC como métrica principal.** Con un 0,17 % de fraude, la exactitud es engañosa: un
  modelo que nunca marca fraude acierta el 99,8 %.
- **Peso de la clase fraude** (`scale_pos_weight` ≈ 497, calculado en el train).
- **Sin fuga de información.** `Time` solo sirve para ordenar y partir los datos; no es una
  feature. Gold no calcula agregados que miren a la etiqueta.
- **Limpieza que descarta, no que rellena.** Inventar un monto sería mentir al modelo. Los
  1 081 duplicados exactos (misma hora, mismos 28 componentes, mismo monto) se quitan; 19 eran
  fraude, así que el modelo ve 473 casos y no 492. Es muy improbable que dos transacciones
  distintas coincidan en los 28 componentes PCA, por eso se tratan como el mismo registro repetido.
- **Hora relativa.** El dataset no trae fecha ni hora reales, solo segundos desde la primera
  transacción. `Hour_of_day` es la hora relativa a ese inicio, no la hora del reloj. Que
  `Is_night` (hora relativa entre 0 y 6) coincida con la noche real supone que la primera
  transacción ocurrió a las 00:00, y el dataset no lo dice. En los datos, `Is_night = 1` tiene una
  tasa de fraude del 0,48 % frente al 0,14 %: úsala como señal del modelo, no como hecho sobre la
  noche.

## Qué necesitas

| | |
|---|---|
| Python | 3.11–3.15 (verificado en 3.14 y 3.15) |
| Ducta | `pip install -r requirements.txt` (Ducta 0.4.0 o posterior y XGBoost; instala PySpark 4.2) |
| Java | 17 o 21 |
| macOS | la librería OpenMP para XGBoost: `brew install libomp`, o en un entorno conda `conda install -c conda-forge llvm-openmp` |
| Datos | `creditcard.csv`, 144 MB, **no incluido en el repositorio** |

El dataset es *Credit Card Fraud Detection* (ULB Machine Learning Group y Worldline), publicado
en Kaggle: <https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud>. Consulta su licencia y su
citación en esa página. Descárgalo en esta carpeta y comprueba que es el mismo archivo con el
que se obtuvieron los resultados:

```bash
shasum -a 256 creditcard.csv
# 76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89
```

## Cómo ejecutarlo

```bash
cd projects/detect_fraud
python -m venv .venv && source .venv/bin/activate
pip install "/ruta/a/ducta[all]"                # mientras Ducta 0.4.0 no esté en PyPI
pip install -r requirements.txt
brew install libomp                              # solo macOS (o: conda install -c conda-forge llvm-openmp)

ducta check -e dev                              # valida config, dependencias y funciones
ducta start --env dev --pipeline ml.fraud_detection   # ejecuta bronze -> silver -> gold -> modelo
```

`ml.fraud_detection` depende de `gold.features`, que depende de `silver.clean`, que depende
de `bronze.ingestion`: Ducta ejecuta la cadena completa en ese orden.

Para comprobar lo que se produjo:

```bash
ducta certify list                              # ejecuciones y su calidad
ducta certify verify --run-id <id>              # integridad del certificado
ducta model list -e dev                         # modelo registrado
ducta model show fraud-detection-model -e dev   # métricas y linaje de la versión
```

## Estructura

```
ducta.yaml                 settings, valores por defecto por capa, entornos
.ducta/schema/             JSON Schemas del editor (`ducta config schema --out .`)
catalog.yaml               cada dataset una vez, con su contrato de calidad
pipelines/
  bronze.ingestion.yaml    bronze
  silver.clean.yaml        silver
  gold.features.yaml       gold
  ml.fraud_detection.yaml  modelo: split, hiperparámetros, nodo de entrenamiento
src/
  bronze.py  silver.py  gold.py  ml.py
requirements.txt
creditcard.csv             datos de entrada (no se versiona ni se modifica: ver "Qué necesitas")
data/                      salida: bronze, silver, gold, modelos, calidad (ignorada por git)
```

## Limitaciones conocidas

- El dataset tiene V1..V28 anonimizadas (PCA): no se puede explicar cada transacción en
  términos de negocio.
- Los resultados son de un solo corte temporal. Antes de confiar en el modelo haría
  validación cruzada temporal (`kfold_splits` de `ducta.mlrun`) y calibraría el umbral de
  decisión sobre validación, no sobre test.
- El artefacto de XGBoost se registra sin validación pickle (aviso de Ducta); el formato
  nativo de XGBoost no lo requiere.
- Con PySpark 3.5 en un JDK 21, el Arrow que trae Spark no funciona al pasar a pandas: en
  ese caso añade `spark.sql.execution.arrow.pyspark.enabled: "false"` a
  `settings.spark_config`. Con PySpark 4.2 (lo que instala `requirements.txt`) no hace falta.
- La puerta de Silver (`row_count` mínimo 270 000) tolera perder un 5 % de las filas; hoy se
  pierde un 0,4 %.
