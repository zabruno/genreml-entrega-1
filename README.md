# GenreML

**Entrega 1 del Proyecto Integrador de Ciencia de Datos · UTN Facultad Regional Mendoza · 5K10, grupo 02**

¿Se puede predecir el género musical de una canción usando únicamente sus características de audio? GenreML prepara el dataset para responder esa pregunta. Una vez iniciado, el DAG de Apache Airflow descarga la fuente, conserva los datos crudos, transforma los registros y publica un CSV validado sin intervención manual. Esta entrega abarca la preparación de los datos para un futuro modelo de clasificación.

## Fuente y dataset

El pipeline consume los archivos Parquet de la configuración `default` y el split `train` del [Spotify Tracks Dataset en Hugging Face](https://huggingface.co/datasets/maharshipandya/spotify-tracks-dataset).

Cada fila del CSV representa una pista de Spotify. El esquema tiene 15 columnas.

| Rol | Columnas |
| --- | --- |
| Clave | `track_id`, identificador único de la pista |
| Predictores | 13 características de audio, entre ellas duración, tempo, energía, bailabilidad y sonoridad |
| Variable objetivo | `track_genre`, etiqueta categórica del género musical |

Si un `track_id` aparece varias veces en la fuente, el pipeline conserva el primer registro leído y su etiqueta de género. Los valores faltantes de las características de audio se registran en los logs de validación.

## Flujo del pipeline

El DAG [`GenreML`](dags/genreML.py) usa la API TaskFlow de **Apache Airflow 3** para encadenar seis tareas. El entorno local corre con **Astro Runtime y Docker**. El código usa **Python**, **pandas** para transformar y validar los datos, y **PyArrow** para leer Parquet.

| Tarea | Qué hace |
| --- | --- |
| `resolve_source_revision` | Consulta el SHA actual del dataset y obtiene las URL de los Parquet desde Hugging Face. |
| `land_bronze` | Descarga o reutiliza los Parquet crudos y escribe un manifiesto con la revisión observada, las URL y las rutas locales. |
| `inspect_bronze` | Registra filas, columnas, tipos de datos y duplicados por `track_id` antes de la limpieza. |
| `build_silver` | Selecciona las 15 columnas, convierte los tipos, descarta filas sin identificador, deduplica por `track_id` y escribe el CSV de Plata. |
| `validate_silver` | Verifica el esquema, más de 1.000 filas, IDs únicos, tipos numéricos y categóricos, una etiqueta de género por fila y que cada columna tenga algún valor. También registra los nulos y la distribución de géneros. |
| `publish_dataset` | Copia el CSV validado a un archivo fechado y actualiza `genreML_tracks_latest.csv`. |

Los archivos quedan en disco. Airflow pasa rutas y estadísticas entre tareas mediante XCom.

## Ejecución local

Con Docker en funcionamiento, Astro CLI instalado y acceso a Hugging Face, ejecutá desde la raíz del repositorio:

```bash
astro dev start
```

Abrí la interfaz de Airflow en `http://localhost:8080` y dispará manualmente el DAG `GenreML`. La primera ejecución descarga los Parquet. Las siguientes reutilizan los archivos que ya existan para la revisión observada. Para volver a descargarlos, activá el parámetro `force` al iniciar el DAG.

El pipeline escribe bajo `include/output/genreML/`:

```text
bronze/revision=<revision>/             # Parquet crudos y manifest.json
silver/revision=<revision>/             # genreML_tracks.csv
genreML_tracks_<AAAA-MM-DD>.csv          # CSV validado de esa fecha
genreML_tracks_latest.csv                # Ruta estable del CSV publicado
```

La revisión organiza el almacenamiento local. Las URL de descarga se consultan por separado y pueden cambiar aunque se haya registrado un SHA. La copia fechada se reemplaza si se vuelve a publicar el mismo día.
