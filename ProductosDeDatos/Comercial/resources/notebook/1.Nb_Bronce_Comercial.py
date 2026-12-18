# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC  
# MAGIC %md
# MAGIC # Bronce Comercial
# MAGIC Cargar los datos de clientes, productos y ventas conservando los valores de origen.

# COMMAND ----------

# Pendiente de implementación.
 
from pyspark.sql import functions as F

ruta_archivo = "/Volumes/comercial/landing/archivos/clientes/clientes_20261101.csv"


df_bronce = (
    spark.read.format("csv")
         .option("header", True)                                  # primera fila = nombres de columnas
         .load(ruta_archivo)                                      # sin inferSchema: todo llega como STRING
         .withColumn("_fecha_ingesta", F.current_timestamp())     # auditoría: cuándo se cargó
)

print("Filas leídas:", df_bronce.count())
display(df_bronce)

# COMMAND ----------

(df_bronce.write
          .format("delta")
          .mode("overwrite")
          .saveAsTable("comercial.bronce.clientes"))

# COMMAND ----------

# MAGIC %sql
# MAGIC select* FROM comercial.bronce.clientes;

# COMMAND ----------

# MAGIC %sql
# MAGIC delete FROM comercial.bronce.clientes;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO comercial.bronce.clientes
# MAGIC FROM (SELECT *, _metadata.file_name AS _archivo, current_timestamp() AS _fecha_ingesta
# MAGIC FROM '/Volumes/comercial/landing/archivos/clientes/')
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true','force' = 'true');

# COMMAND ----------

# MAGIC %sql
# MAGIC select* FROM comercial.bronce.clientes;

# COMMAND ----------

from pyspark.sql import functions as F

ruta_archivo = "/Volumes/comercial/landing/archivos/productos/productos_20261101.csv"


df_bronce = (
    spark.read.format("csv")
         .option("header", True)                                  # primera fila = nombres de columnas
         .load(ruta_archivo)                                      # sin inferSchema: todo llega como STRING
         .withColumn("_fecha_ingesta", F.current_timestamp())     # auditoría: cuándo se cargó
)

print("Filas leídas:", df_bronce.count())
display(df_bronce)

# COMMAND ----------

(df_bronce.write
          .format("delta")
          .mode("overwrite")
          .saveAsTable("comercial.bronce.productos"))

# COMMAND ----------

# MAGIC %sql
# MAGIC delete FROM comercial.bronce.productos;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO comercial.bronce.productos
# MAGIC FROM (SELECT *, _metadata.file_name AS _archivo, current_timestamp() AS _fecha_ingesta
# MAGIC FROM '/Volumes/comercial/landing/archivos/productos/')
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true','force' = 'true');

# COMMAND ----------

# MAGIC %sql
# MAGIC select * FROM comercial.bronce.productos;

# COMMAND ----------

from pyspark.sql import functions as F

ruta_archivo = "/Volumes/comercial/landing/archivos/ventas/ventas_20261101.csv"


df_bronce = (
    spark.read.format("csv")
         .option("header", True)                                  # primera fila = nombres de columnas
         .load(ruta_archivo)                                      # sin inferSchema: todo llega como STRING
         .withColumn("_fecha_ingesta", F.current_timestamp())     # auditoría: cuándo se cargó
)

print("Filas leídas:", df_bronce.count())
display(df_bronce)

# COMMAND ----------

(df_bronce.write
          .format("delta")
          .mode("overwrite")
          .saveAsTable("comercial.bronce.ventas"))

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from comercial.bronce.ventas

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from comercial.bronce.ventas

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO comercial.bronce.ventas
# MAGIC FROM (SELECT *, _metadata.file_name AS _archivo, current_timestamp() AS _fecha_ingesta
# MAGIC FROM '/Volumes/comercial/landing/archivos/ventas/')
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true','force' = 'true');
# MAGIC
# MAGIC  

# COMMAND ----------

# MAGIC  %sql
# MAGIC select * from comercial.bronce.ventas
# MAGIC --ultimo 8:59
