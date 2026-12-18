# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC  
# MAGIC %md
# MAGIC # Plata Productos SCD2
# MAGIC Conservar el historial de cambios de cada producto con fechas de vigencia y una versión activa.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS comercial.plata.productos (
# MAGIC   Producto_id          STRING NOT NULL COMMENT 'Código del producto',
# MAGIC   Nombre               STRING         COMMENT 'Nombre normalizado del producto',
# MAGIC   Categoria            STRING         COMMENT 'Categoría del producto',
# MAGIC   Precio               DECIMAL(18,2)  COMMENT 'Precio del producto',
# MAGIC   Fecha_actualizacion  DATE           COMMENT 'Fecha de actualización en origen',
# MAGIC   FechaIngesta         TIMESTAMP      COMMENT 'Fecha de carga en Bronce',
# MAGIC   FechaProceso         TIMESTAMP      COMMENT 'Fecha de procesamiento en Plata'
# MAGIC )
# MAGIC USING DELTA
# MAGIC CLUSTER BY AUTO
# MAGIC COMMENT 'Productos limpios y validados por código de producto'
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.autoOptimize.optimizeWrite' = 'true',
# MAGIC   'delta.autoOptimize.autoCompact'   = 'true',
# MAGIC   'delta.enableChangeDataFeed'       = 'true',
# MAGIC   'clusterByAuto'                    = 'true'
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Leer productos desde Bronce (PySpark)
# MAGIC La celda siguiente lee `comercial.bronce.productos` y muestra el total de filas, el esquema y los registros.
# MAGIC
# MAGIC Verifica las columnas `producto_id`, `nombre`, `categoria`, `precio` y `fecha_actualizacion` junto con los campos de auditoría disponibles.

# COMMAND ----------

from pyspark.sql import functions as F

df_bronce = spark.table("comercial.bronce.productos")

print("Filas en bronce:", df_bronce.count())
print("Columnas en bronce:", df_bronce.columns)
df_bronce.printSchema()
display(df_bronce)

 

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Renombrar las columnas a los nombres de plata (PySpark)
# MAGIC `withColumnRenamed("nombre_actual", "NombreNuevo")` cambia el nombre de una columna sin tocar los datos.
# MAGIC Encadenamos uno por columna para que se vea claramente **de dónde sale** cada columna de plata.
# MAGIC
# MAGIC **Qué esperar:** la lista de columnas en PascalCase: `NumeroIdentificacion`, `TipoIdentificacion`, `Nombres`…

# COMMAND ----------

 

df_renombrado = (
    df_bronce
        .withColumnRenamed("producto_id", "Producto_id")
        .withColumnRenamed("nombre", "Nombre")
        .withColumnRenamed("categoria", "Categoria")
        .withColumnRenamed("precio", "Precio")
        .withColumnRenamed("fecha_actualizacion", "Fecha_actualizacion")
        .withColumnRenamed("_fecha_ingesta", "FechaIngesta")
)

# Validar columnas renombradas
print("Columnas en plata:", df_renombrado.columns)

# Visualizar registros
display(df_renombrado)

# COMMAND ----------

# Limpiar identificador del producto
df_sin_separadores = df_renombrado.withColumn(
    "Producto_id", F.trim("Producto_id")
)

# Eliminar productos sin identificador
df_sin_nulos = df_sin_separadores.filter(
    F.col("Producto_id").isNotNull() &
    (F.col("Producto_id") != "")
)

# Convertir precio a decimal y validar que sea positivo
df_id_valida = (
    df_sin_nulos
        .withColumn("Precio", F.expr("try_cast(Precio AS DECIMAL(12,2))"))
        .filter(F.col("Precio") > 0)
)

# Validar resultados
print(f"Bronce: {df_renombrado.count()} | Sin nulos: {df_sin_nulos.count()} | Productos válidos: {df_id_valida.count()}")

display(df_id_valida)

# COMMAND ----------

df_rechazados = df_renombrado.filter(
    F.col("Producto_id").isNull() |
    (F.trim("Producto_id") == "") |
    F.expr("try_cast(Precio AS DECIMAL(12,2))").isNull() |
    (F.expr("try_cast(Precio AS DECIMAL(12,2))") <= 0)
)

display(df_rechazados)

# COMMAND ----------

 
display(
    df_sin_nulos
        .select("Producto_id", "Nombre", "Categoria", "Precio")
        .filter(
            F.expr("try_cast(Precio AS DECIMAL(12,2))").isNull() |
            (F.expr("try_cast(Precio AS DECIMAL(12,2))") <= 0)
        )
)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Leer datos desde la capa Bronce
df_bronce = spark.table("comercial.bronce.productos")

# 2. Renombrar las columnas
df_renombrado = (
    df_bronce
    .withColumnRenamed("producto_id", "Producto_id")
    .withColumnRenamed("nombre", "Nombre")
    .withColumnRenamed("categoria", "Categoria")
    .withColumnRenamed("precio", "Precio")
    .withColumnRenamed("fecha_actualizacion", "Fecha_actualizacion")
    .withColumnRenamed("_fecha_ingesta", "FechaIngesta")
)

# 3. Definir ventana para eliminar duplicados por producto y día
ventana = Window.partitionBy(
    "Producto_id",
    F.to_date("_fecha_ts")
).orderBy(
    F.col("_fecha_ts").desc(),
    F.col("FechaIngesta").desc()
)

# 4. Aplicar reglas de limpieza y transformación
df_paso_python = (
    df_renombrado

    # Aplicar trim a todas las columnas de texto
    .select([
        F.trim(F.col(c)).alias(c) if t == "string" else F.col(c)
        for c, t in df_renombrado.dtypes
    ])

    # Descartar filas sin producto_id
    .filter(
        F.col("Producto_id").isNotNull() &
        (F.col("Producto_id") != "")
    )

    # Aplicar mayúscula inicial
    .withColumn("Nombre", F.initcap("Nombre"))
    .withColumn("Categoria", F.initcap("Categoria"))

    # Convertir precio a DECIMAL(12,2)
    .withColumn(
        "Precio",
        F.expr("try_cast(Precio AS DECIMAL(12,2))")
    )

    # Descartar precios nulos, inválidos o menores o iguales a cero
    .filter(
        F.col("Precio").isNotNull() &
        (F.col("Precio") > 0)
    )

    # Convertir fecha de actualización a timestamp
    .withColumn(
        "_fecha_ts",
        F.expr("try_cast(Fecha_actualizacion AS TIMESTAMP)")
    )

    # Eliminar duplicados conservando la actualización más reciente
    .withColumn("rn", F.row_number().over(ventana))
    .filter(F.col("rn") == 1)

    # Convertir fecha al formato DATE de Plata
    .withColumn("Fecha_actualizacion", F.to_date("_fecha_ts"))

    # Eliminar columnas auxiliares
    .drop("rn", "_fecha_ts")
)

# 5. Crear vista temporal para utilizar en SQL
df_paso_python.createOrReplaceTempView("vw_productos_paso_python")

# 6. Validar cantidad de registros
total_bronce = df_bronce.count()
total_limpios = df_paso_python.count()

print("Registros en Bronce:", total_bronce)
print("Registros después de limpieza:", total_limpios)
print("Registros descartados:", total_bronce - total_limpios)

# 7. Visualizar resultado
display(df_paso_python)

# COMMAND ----------

# MAGIC  
# MAGIC
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW vw_productos_limpios AS
# MAGIC WITH estandarizado AS (
# MAGIC   SELECT Producto_id,
# MAGIC          Nombre,
# MAGIC          Categoria,
# MAGIC          try_cast(Precio AS DECIMAL(12,2)) AS Precio,
# MAGIC          coalesce(
# MAGIC              try_to_date(trim(Fecha_actualizacion), 'yyyy-MM-dd'),
# MAGIC              try_to_date(trim(Fecha_actualizacion), 'dd/MM/yyyy')
# MAGIC          ) AS Fecha_actualizacion,
# MAGIC          FechaIngesta
# MAGIC   FROM vw_productos_paso_python
# MAGIC )
# MAGIC SELECT * EXCEPT (n)
# MAGIC FROM (
# MAGIC   SELECT *,
# MAGIC          row_number() OVER (
# MAGIC              PARTITION BY Producto_id
# MAGIC              ORDER BY Fecha_actualizacion DESC, FechaIngesta DESC
# MAGIC          ) AS n
# MAGIC   FROM estandarizado
# MAGIC )
# MAGIC WHERE n = 1;

# COMMAND ----------

 

resultado = spark.sql("""
    INSERT OVERWRITE comercial.plata.productos
        (Producto_id, Nombre, Categoria, Precio,
         Fecha_actualizacion, FechaIngesta, FechaProceso)
    SELECT Producto_id, Nombre, Categoria, Precio,
           Fecha_actualizacion, FechaIngesta,
           current_timestamp() AS FechaProceso
    FROM vw_productos_limpios
""")

display(resultado)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT count(*) FROM comercial.bronce.productos) AS FilasBronce,
# MAGIC        (SELECT count(*) FROM comercial.plata.productos) AS FilasPlata,
# MAGIC        (SELECT count(*) FROM comercial.bronce.productos) -
# MAGIC        (SELECT count(*) FROM comercial.plata.productos) AS Descartadas;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM comercial.plata.Productos
# MAGIC -- ultimo 10:03

# COMMAND ----------

# MAGIC %md
# MAGIC **Siguiente paso:** abre `3.Nb_Oro_Clientes`.
# MAGIC >>>>>>> Stashed changes
