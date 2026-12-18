# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC  
# MAGIC %md
# MAGIC # Plata Clientes SCD2
# MAGIC Conservar el historial de cambios de cada cliente con fechas de vigencia y una versión activa.

# COMMAND ----------

# MAGIC  
# MAGIC  %sql
# MAGIC  CREATE TABLE IF NOT EXISTS comercial.plata.clientes (
# MAGIC  Cliente_id STRING NOT NULL COMMENT 'Número de documento del cliente: solo dígitos, de 8 a 10 caracteres',
# MAGIC  Nombre              STRING    COMMENT 'Nombres del cliente con Mayúscula Inicial',
# MAGIC     Email                STRING    COMMENT 'Correo electrónico en minúsculas; null si no era válido',
# MAGIC    Ciudad               STRING    COMMENT 'Nombre oficial de la ciudad de residencia',
# MAGIC     Segmento               STRING    COMMENT 'Segmento',
# MAGIC    Fecha_actualizacion        DATE      COMMENT 'Fecha en que el cliente se registró',
# MAGIC    FechaIngesta         TIMESTAMP COMMENT 'Auditoría: momento en que la fila se cargó en bronce',
# MAGIC   FechaProceso         TIMESTAMP COMMENT 'Auditoría: momento en que la fila se procesó en plata'
# MAGIC )
# MAGIC CLUSTER BY AUTO
# MAGIC COMMENT 'Clientes limpios, validados y sin duplicados por id '
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.autoOptimize.optimizeWrite' = 'true',
# MAGIC   'delta.autoOptimize.autoCompact'   = 'true',
# MAGIC   'delta.enableChangeDataFeed'       = 'true',
# MAGIC   'clusterByAuto'                    = 'true'
# MAGIC );

# COMMAND ----------

# MAGIC %sql select * from comercial.bronce.clientes

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Leer la tabla de bronce (PySpark)
# MAGIC `spark.table("catálogo.schema.tabla")` devuelve la tabla como DataFrame. Los nombres de columna son los del CSV.
# MAGIC
# MAGIC **Qué esperar:** `Filas en bronce: 123` y la lista de columnas originales (`numero_identificacion`, `tipo_identificacion`…).

# COMMAND ----------

from pyspark.sql import functions as F

df_bronce = spark.table("comercial.bronce.clientes")

print("Filas en bronce:", df_bronce.count())
print("Columnas en bronce:", df_bronce.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Renombrar las columnas a los nombres de plata (PySpark)
# MAGIC `withColumnRenamed("nombre_actual", "NombreNuevo")` cambia el nombre de una columna sin tocar los datos.
# MAGIC Encadenamos uno por columna para que se vea claramente **de dónde sale** cada columna de plata.
# MAGIC
# MAGIC **Qué esperar:** la lista de columnas en PascalCase: `NumeroIdentificacion`, `TipoIdentificacion`, `Nombres`…

# COMMAND ----------

 
display(df_bronce)

# COMMAND ----------

df_renombrado = (
    df_bronce
        .withColumnRenamed("cliente_id", "Cliente_id")
        .withColumnRenamed("nombre", "Nombre")      
        .withColumnRenamed("email", "Email")  
        .withColumnRenamed("ciudad", "Ciudad")
        .withColumnRenamed("segmento", "Segmento")
        .withColumnRenamed("fecha_actualizacion", "Fecha_actualizacion")   
        .withColumnRenamed("_fecha_ingesta", "FechaIngesta")
)

print("Columnas en plata:", df_renombrado.columns)

# COMMAND ----------

display(df_renombrado)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Filtrar las identificaciones inválidas (PySpark)
# MAGIC Regla de negocio: el número de identificación es **obligatorio** y debe tener **mínimo 8 dígitos** (y máximo 10).
# MAGIC 1. `F.regexp_replace(col, r"[.\s-]", "")`: quita puntos, espacios (`\s`) y guiones que la gente escribe a mano.
# MAGIC    Así `1.020.345.678` queda `1020345678`, y una identificación de solo espacios queda vacía.
# MAGIC 2. **Filtro de nulos:** `F.col(...).isNotNull()` y distinta de `""` elimina los clientes **sin** identificación.
# MAGIC 3. **Filtro de dígitos:** `rlike("^[0-9]{8,10}$")` deja solo las identificaciones que son **de 8 a 10 dígitos**
# MAGIC    (`^` inicio, `$` fin). Se eliminan las que tienen **menos de 8 dígitos**, más de 10 o letras.
# MAGIC
# MAGIC **Qué esperar:** `Bronce: 123 | Sin nulos: 115 | Con dígitos válidos: 106`.

# COMMAND ----------

MIN_DIGITOS, MAX_DIGITOS = 8, 10                       # regla de negocio del documento

df_sin_separadores = df_renombrado.withColumn(
    "Cliente_id", F.regexp_replace("Cliente_id", r"[.\s-]", "")
)

df_sin_nulos = df_sin_separadores.filter(
    F.col("Cliente_id").isNotNull() & (F.col("Cliente_id") != "")
)

df_id_valida = df_sin_nulos.filter(
    F.col("Cliente_id").rlike(f"^[0-9]{{{MIN_DIGITOS},{MAX_DIGITOS}}}$")
)

print(f"Bronce: {df_renombrado.count()} | Sin nulos: {df_sin_nulos.count()} | Con dígitos válidos: {df_id_valida.count()}")

# COMMAND ----------

display(df_renombrado)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 · ¿Cuáles se eliminaron por el número de dígitos?
# MAGIC `subtract` devuelve las filas del primer DataFrame que **no** están en el segundo.
# MAGIC
# MAGIC **Qué esperar:** 9 filas: con letras (`N/A`, `SIN DATO`, `10234A5678`…) o con muy pocos o demasiados dígitos
# MAGIC (`12345`, `1234567`, `123456789012`…).

# COMMAND ----------

display(
    df_sin_nulos.select("Cliente_id", "Nombre", "Ciudad")
                .subtract(df_id_valida.select("Cliente_id", "Nombre", "Ciudad"))
                .withColumn("Digitos", F.length("Cliente_id"))
)

 

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Limpiar nombres,ciudad y segmento (PySpark)
# MAGIC Cada `withColumn` **reemplaza** la columna por su versión limpia:
# MAGIC
# MAGIC  
# MAGIC
# MAGIC **Qué esperar:** nombres, correos y teléfonos ya limpios; ciudades y fechas todavía sin tocar.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Leer datos desde la capa Bronce
df_bronce = spark.table("comercial.bronce.clientes")

# 2. Renombrar las columnas
df_renombrado = (
    df_bronce
    .withColumnRenamed("cliente_id", "Cliente_id")
    .withColumnRenamed("nombre", "Nombre")
    .withColumnRenamed("email", "Email")
    .withColumnRenamed("ciudad", "Ciudad")
    .withColumnRenamed("segmento", "Segmento")
    .withColumnRenamed("fecha_actualizacion", "Fecha_actualizacion")
    .withColumnRenamed("_fecha_ingesta", "FechaIngesta")
)

# 3. Definir ventana para eliminar duplicados por cliente y día
ventana = Window.partitionBy(
    "Cliente_id",
    F.to_date("Fecha_actualizacion")
).orderBy(
    F.to_timestamp("Fecha_actualizacion").desc()
)

# 4. Aplicar reglas de limpieza y transformación
df_paso_python = (
    df_renombrado

    # Aplicar trim a todas las columnas de texto
    .select([
        F.trim(F.col(c)).alias(c) if t == "string" else F.col(c)
        for c, t in df_renombrado.dtypes
    ])

    # Descartar filas sin cliente_id
    .filter(
        F.col("Cliente_id").isNotNull() &
        (F.col("Cliente_id") != "")
    )

    # Aplicar mayúscula inicial
    .withColumn("Nombre", F.initcap("Nombre"))
    .withColumn("Ciudad", F.initcap("Ciudad"))
    .withColumn("Segmento", F.initcap("Segmento"))

    # Convertir email a minúsculas
    .withColumn("Email", F.lower("Email"))

    # Convertir email sin @ a NULL
    .withColumn(
        "Email",
        F.when(
            F.col("Email").contains("@"),
            F.col("Email")
        ).otherwise(None)
    )

    # Eliminar duplicados conservando la actualización más reciente
    .withColumn("rn", F.row_number().over(ventana))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# 5. Crear vista temporal para utilizar en SQL
df_paso_python.createOrReplaceTempView("vw_clientes_paso_python")

# 6. Validar cantidad de registros
total_bronce = df_bronce.count()
total_limpios = df_paso_python.count()

print("Registros en Bronce:", total_bronce)
print("Registros después de limpieza:", total_limpios)
print("Registros descartados:", total_bronce - total_limpios)

# 7. Visualizar resultado
display(df_paso_python)

# COMMAND ----------

display(df_paso_python )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW vw_clientes_limpios AS
# MAGIC WITH estandarizado AS (
# MAGIC   SELECT Cliente_id, Nombre, Email, Ciudad, Segmento,   coalesce(try_to_date(trim(Fecha_actualizacion), 'yyyy-MM-dd'),
# MAGIC                   try_to_date(trim(Fecha_actualizacion), 'dd/MM/yyyy'))                  AS FechaRegistro,
# MAGIC          
# MAGIC          FechaIngesta
# MAGIC   FROM vw_clientes_paso_python
# MAGIC )
# MAGIC SELECT * EXCEPT (n)
# MAGIC FROM (
# MAGIC   SELECT *, row_number() OVER (PARTITION BY Cliente_id ORDER BY FechaRegistro DESC) AS n
# MAGIC   FROM estandarizado
# MAGIC )
# MAGIC WHERE n = 1;  

# COMMAND ----------

# MAGIC %sql
# MAGIC select *  FROM  vw_clientes_limpios

# COMMAND ----------

resultado = spark.sql("""
    INSERT OVERWRITE comercial.plata.clientes
        (Cliente_id, Nombre, Email, Ciudad,
         Segmento, Fecha_actualizacion, FechaIngesta,FechaProceso)
    SELECT Cliente_id, Nombre, Email, Ciudad,
         Segmento, current_timestamp() as Fecha_actualizacion , FechaIngesta, current_timestamp() AS FechaProceso
    FROM vw_clientes_limpios
""")
display(resultado)

# COMMAND ----------

# MAGIC %md
# MAGIC **Siguiente paso:** abre `3.Nb_Oro_Clientes`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT count(*) FROM comercial.bronce.clientes)                                                  AS FilasBronce,
# MAGIC        (SELECT count(*) FROM comercial.plata.clientes)                                                   AS FilasPlata,
# MAGIC        (SELECT count(*) FROM comercial.bronce.clientes) - (SELECT count(*) FROM comercial.plata.clientes) AS Descartadas;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM comercial.plata.clientes 
# MAGIC --9:01 ultimo
# MAGIC  
