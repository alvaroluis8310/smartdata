# Databricks notebook source
# MAGIC %md
# MAGIC # 2.3 · Plata Ventas
# MAGIC **Origen** · comercial.bronce.ventas → **Destino** · comercial.plata.ventas
# MAGIC 
# MAGIC Ejecuta primero **2.1 Clientes** y **2.2 Productos** con sus versiones históricas. Cada dimensión necesita FechaInicio y FechaFin. El precio y la ciudad se consultan a la fecha de la venta, incluso si la versión ya está cerrada. Ventas conserva una fila por Venta_id.
# MAGIC 
# MAGIC ## 1 · Crear la tabla Delta
# MAGIC La primera celda crea la tabla o completa las tres columnas nuevas de la versión anterior. Los registros existentes no se actualizan. Evita ejecutar dos cargas a la vez.

# COMMAND ----------

from pyspark.sql import functions as F
spark.sql("""
CREATE TABLE IF NOT EXISTS comercial.plata.ventas (
  Venta_id STRING NOT NULL COMMENT 'Identificador de la venta',
  Fecha_venta TIMESTAMP NOT NULL COMMENT 'Momento de la venta',
  Cliente_id STRING NOT NULL,
  Producto_id STRING NOT NULL,
  Cantidad INT NOT NULL,
  Ciudad STRING COMMENT 'Ciudad del cliente al vender',
  PrecioUnitario DECIMAL(12,2) COMMENT 'Precio histórico',
  Monto DECIMAL(23,2) COMMENT 'Cantidad por precio unitario',
  FechaIngesta TIMESTAMP,
  FechaProceso TIMESTAMP NOT NULL
) USING DELTA
CLUSTER BY AUTO
COMMENT 'Ventas validadas con carga incremental por Venta_id'
TBLPROPERTIES ('delta.enableChangeDataFeed'='true')
""")
destino = spark.table("comercial.plata.ventas")
tipos = {c.lower():t for c,t in destino.dtypes}
esperados = dict(venta_id="string", fecha_venta="timestamp", cliente_id="string",
                 producto_id="string", cantidad="int", fechaingesta="timestamp", fechaproceso="timestamp")
if any(tipos.get(k)!=v for k,v in esperados.items()):
    raise ValueError(f"Revisar esquema existente antes de insertar: {tipos}")
if destino.groupBy(F.trim("Venta_id")).count().filter("count > 1").take(1):
    raise ValueError("Plata ya contiene identificadores duplicados. Revisar antes de continuar.")
# Compatibilidad con la tabla de Ventas del primer ejercicio
extras = {"Ciudad":"STRING","PrecioUnitario":"DECIMAL(12,2)","Monto":"DECIMAL(23,2)"}
for nombre, tipo in extras.items():
    if nombre.lower() in tipos and tipos[nombre.lower()] != tipo.lower():
        raise ValueError(f"Revisar {nombre} en Plata. Se espera {tipo}.")
nuevas_cols = [f"{n} {t}" for n,t in extras.items() if n.lower() not in tipos]
if nuevas_cols:
    spark.sql("ALTER TABLE comercial.plata.ventas ADD COLUMNS (" + ", ".join(nuevas_cols) + ")")
display(spark.sql("DESCRIBE TABLE comercial.plata.ventas"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Leer Bronce con PySpark
# MAGIC Comprueba los cinco campos de ventas. El horario de referencia es Colombia.

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "America/Bogota")
df_bronce = spark.table("comercial.bronce.ventas")
campos = ["venta_id","fecha_venta","cliente_id","producto_id","cantidad"]
columnas = {c.lower(): c for c in df_bronce.columns}
faltan = set(campos) - columnas.keys()
if faltan:
    raise ValueError(f"Faltan columnas en Bronce: {faltan}")
print("Filas en Bronce", df_bronce.count())
df_bronce.printSchema()
display(df_bronce.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Renombrar las columnas para Plata
# MAGIC Aplica trim a los identificadores, la fecha y la cantidad antes de convertirlos. Conserva la fecha de ingesta si está disponible.

# COMMAND ----------

ingesta = next((columnas[k] for k in ("_fecha_ingesta","fechaingesta","fecha_ingesta") if k in columnas), None)
df_renombrado = df_bronce.select(
    *[F.trim(F.col(columnas[c]).cast("string")).alias(c.capitalize()) for c in campos],
    (F.col(ingesta) if ingesta else F.lit(None)).alias("FechaIngesta")
)
df_renombrado.createOrReplaceTempView("vw_ventas_origen")
display(df_renombrado.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Convertir la fecha y la cantidad
# MAGIC Se admiten fechas ISO y día/mes/año con o sin hora. Una cantidad fraccionaria o fuera del rango de INT queda en NULL para revisión.

# COMMAND ----------

df_paso_python = spark.sql("""
SELECT Venta_id, Cliente_id, Producto_id,
       Fecha_venta AS FechaOriginal, Cantidad AS CantidadOriginal,
       coalesce(try_cast(Fecha_venta AS TIMESTAMP),
                try_to_timestamp(Fecha_venta,'dd/MM/yyyy HH:mm:ss'),
                try_to_timestamp(Fecha_venta,'dd/MM/yyyy HH:mm'),
                try_to_timestamp(Fecha_venta,'dd/MM/yyyy')) AS Fecha_venta,
       CASE WHEN Cantidad RLIKE '^[+-]?[0-9]+$' THEN try_cast(Cantidad AS INT) END AS Cantidad,
       try_cast(FechaIngesta AS TIMESTAMP) AS FechaIngesta
FROM vw_ventas_origen
""")
df_paso_python.createOrReplaceTempView("vw_ventas_paso_python")
display(df_paso_python.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Preparar las versiones de Clientes y Productos
# MAGIC Admite Cliente_id o ClienteId, y Producto_id o ProductoId. Las fechas de vigencia tienen que ser DATE o TIMESTAMP. Se detiene la carga ante intervalos inválidos o superpuestos para evitar que una venta se multiplique. Una fecha de actualización aislada no permite determinar la vigencia.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Preparar historial utilizando los campos existentes en Plata
def preparar_historial(tabla, clave, atributo, vista):

    # 1. Leer tabla de Plata
    df = spark.table("comercial.plata." + tabla)

    # 2. Seleccionar campos y definir inicio de vigencia
    hist = (
        df.select(
            F.trim(F.col(clave).cast("string")).alias(clave),
            F.col(atributo).alias(atributo),
            F.expr(
                "try_cast(Fecha_actualizacion AS TIMESTAMP)"
            ).alias("FechaInicio")
        )
        .filter(
            F.col(clave).isNotNull() &
            (F.col(clave) != "") &
            F.col("FechaInicio").isNotNull()
        )
        .distinct()
    )

    # 3. Definir ventana por identificador
    ventana = Window.partitionBy(clave).orderBy("FechaInicio")

    # 4. Calcular fecha fin y registro vigente
    hist = (
        hist
        .withColumn(
            "FechaFin",
            F.lead("FechaInicio").over(ventana)
        )
        .withColumn(
            "EsActual",
            F.col("FechaFin").isNull()
        )
    )

    # 5. Validar intervalos de vigencia
    errores = hist.filter(
        F.col("FechaFin").isNotNull() &
        (F.col("FechaFin") <= F.col("FechaInicio"))
    )

    if errores.take(1):
        display(errores)
        raise ValueError(f"Revisa las fechas duplicadas de {tabla}")

    # 6. Crear vista temporal
    hist.createOrReplaceTempView(vista)

    # 7. Validar resultados
    print(f"Tabla: {tabla} | Registros: {hist.count()}")
    display(hist)


# Preparar historial de clientes
preparar_historial(
    "clientes",
    "Cliente_id",
    "Ciudad",
    "vw_clientes_hist"
)

# Preparar historial de productos
preparar_historial(
    "productos",
    "Producto_id",
    "Precio",
    "vw_productos_hist"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Aplicar las reglas de negocio en Spark SQL
# MAGIC Se incluye el instante de inicio y se excluye el de cierre. Si la venta coincide con un cambio de precio, utiliza el nuevo. Los LEFT JOIN permiten revisar ventas sin correspondencia. Se informa el primer motivo de rechazo.

# COMMAND ----------

# 1. Validar ventas con el historial de clientes y productos
df_validacion = spark.sql("""
    SELECT
        v.*,
        TRIM(c.Ciudad) AS Ciudad,
        TRY_CAST(p.Precio AS DECIMAL(12,2)) AS PrecioUnitario,

        CASE
            WHEN NULLIF(TRIM(v.Venta_id), '') IS NULL
                THEN 'Falta venta_id'

            WHEN v.Fecha_venta IS NULL
                THEN 'Fecha de venta inválida'

            WHEN v.Cantidad IS NULL OR v.Cantidad <= 0
                THEN 'Cantidad inválida'

            WHEN c.Cliente_id IS NULL
                THEN 'Cliente inexistente o sin vigencia'

            WHEN p.Producto_id IS NULL
                THEN 'Producto inexistente o sin vigencia'

            WHEN TRY_CAST(p.Precio AS DECIMAL(12,2)) IS NULL
                OR TRY_CAST(p.Precio AS DECIMAL(12,2)) <= 0
                THEN 'Precio inválido'

            ELSE 'Válida'
        END AS Motivo

    FROM vw_ventas_paso_python v

    -- Validar cliente vigente en la fecha de venta
    LEFT JOIN vw_clientes_hist c
        ON TRIM(v.Cliente_id) = c.Cliente_id
        AND c.FechaInicio <= v.Fecha_venta
        AND (c.FechaFin IS NULL OR v.Fecha_venta < c.FechaFin)

    -- Validar producto vigente en la fecha de venta
    LEFT JOIN vw_productos_hist p
        ON TRIM(v.Producto_id) = p.Producto_id
        AND p.FechaInicio <= v.Fecha_venta
        AND (p.FechaFin IS NULL OR v.Fecha_venta < p.FechaFin)
""")

# 2. Crear vista temporal
df_validacion.createOrReplaceTempView("vw_ventas_validacion")

# 3. Separar ventas válidas y rechazadas
df_id_valida = df_validacion.filter(F.col("Motivo") == "Válida")

df_rechazados = df_validacion.filter(F.col("Motivo") != "Válida")

# 4. Validar cantidad de registros
print("Total ventas:", df_validacion.count())
print("Ventas válidas:", df_id_valida.count())
print("Ventas rechazadas:", df_rechazados.count())

# 5. Visualizar resumen de validaciones
display(df_validacion.groupBy("Motivo").count())

# 6. Visualizar ventas rechazadas
display(df_rechazados)

# 7. Visualizar ventas válidas
display(df_id_valida)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Calcular el monto y eliminar duplicados
# MAGIC Para cada Venta_id se elige la primera ingesta válida del lote. Si hay empate, se ordena por fecha de venta, cliente, producto y cantidad. El resultado queda en vw_ventas_limpias.

# COMMAND ----------

# 1. Eliminar duplicados por Venta_id y calcular el monto
deduplicar = """
    SELECT
        Venta_id,
        Fecha_venta,
        Cliente_id,
        Producto_id,
        Cantidad,
        Ciudad,
        PrecioUnitario,
        CAST(Cantidad * PrecioUnitario AS DECIMAL(23,2)) AS Monto,
        FechaIngesta
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY Venta_id
                ORDER BY FechaIngesta ASC NULLS LAST,
                         Fecha_venta,
                         Cliente_id,
                         Producto_id,
                         Cantidad
            ) AS rn

        FROM vw_ventas_validacion
        WHERE Motivo = 'Válida'
    ) t
    WHERE rn = 1
"""

# 2. Crear DataFrame de ventas limpias
df_limpios = spark.sql(deduplicar)

# 3. Crear vista temporal
df_limpios.createOrReplaceTempView("vw_ventas_limpias")

# 4. Identificar ventas que todavía no existen en Plata
pendientes = """
    SELECT v.*
    FROM vw_ventas_limpias v
    LEFT ANTI JOIN comercial.plata.ventas p
        ON TRIM(p.Venta_id) = TRIM(v.Venta_id)
"""

df_pendientes = spark.sql(pendientes)

# 5. Identificar ventas duplicadas en el origen
df_duplicados = spark.sql("""
    SELECT
        Venta_id,
        COUNT(*) AS Repeticiones
    FROM vw_ventas_validacion
    WHERE Motivo = 'Válida'
    GROUP BY Venta_id
    HAVING COUNT(*) > 1
""")

# 6. Validar cantidad de registros
print("Ventas válidas:", df_id_valida.count())
print("Ventas sin duplicados:", df_limpios.count())
print("Duplicados eliminados:", df_id_valida.count() - df_limpios.count())
print("Ventas existentes en Plata:", df_limpios.count() - df_pendientes.count())
print("Ventas nuevas por insertar:", df_pendientes.count())

# 7. Visualizar ventas duplicadas
display(df_duplicados)

# 8. Visualizar ventas limpias con el monto calculado
display(df_limpios)

# 9. Visualizar ventas pendientes de insertar en Plata
display(df_pendientes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Insertar ventas nuevas en Plata
# MAGIC MERGE compara por Venta_id. Al reenviar una venta, se conserva la fila original, incluido su precio histórico. Las ventas antiguas que ya estaban en la tabla sin monto se muestran al final para su revisión.

# COMMAND ----------

# 1. Contar registros existentes en Plata antes de la carga
antes = spark.table("comercial.plata.ventas").count()

# 2. Contar ventas pendientes de insertar
nuevas = df_pendientes.count()

# 3. Insertar únicamente ventas nuevas mediante MERGE
resultado = spark.sql("""
    MERGE INTO comercial.plata.ventas AS p
    USING vw_ventas_limpias AS v
    ON TRIM(p.Venta_id) = TRIM(v.Venta_id)

    WHEN NOT MATCHED THEN
    INSERT (
        Venta_id,
        Fecha_venta,
        Cliente_id,
        Producto_id,
        Cantidad,
        Ciudad,
        PrecioUnitario,
        Monto,
        FechaIngesta,
        FechaProceso
    )
    VALUES (
        v.Venta_id,
        v.Fecha_venta,
        v.Cliente_id,
        v.Producto_id,
        v.Cantidad,
        v.Ciudad,
        v.PrecioUnitario,
        v.Monto,
        v.FechaIngesta,
        current_timestamp()
    )
""")

# 4. Visualizar resultado del MERGE
display(resultado)

# 5. Contar registros después de la carga
despues = spark.table("comercial.plata.ventas").count()

# 6. Validar resultados de la carga incremental
print("Registros en Plata antes de la carga:", antes)
print("Ventas pendientes de insertar:", nuevas)
print("Ventas insertadas:", despues - antes)
print("Total registros en Plata:", despues)

# 7. Validar que se insertaron las ventas esperadas
if (despues - antes) == nuevas:
    print("Carga realizada correctamente.")
else:
    print("Revisar diferencias en la carga.")

# 8. Visualizar tabla final de ventas en Plata
display(spark.table("comercial.plata.ventas"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Conciliar Bronce y Plata
# MAGIC Al repetir el mismo lote deben aparecer cero inserciones. Comprueba también el cálculo del monto y los datos históricos faltantes.

# COMMAND ----------

despues = spark.table("comercial.plata.ventas").count()
bronce = df_bronce.count()
rechazadas = df_rechazados.count()
unicas = df_limpios.count()
restantes = spark.sql(pendientes).count()
print("Bronce", bronce, "| Rechazadas o pendientes de vigencia", rechazadas)
print("Duplicadas en origen", bronce - rechazadas - unicas, "| Ya en Plata", unicas - nuevas)
print("Insertadas", despues - antes, "| Total en Plata", despues, "| Por insertar", restantes)
assert despues - antes == nuevas and restantes == 0, "Revisar conciliación y cargas concurrentes"
display(spark.sql("SELECT * FROM comercial.plata.ventas ORDER BY Fecha_venta DESC LIMIT 100"))
display(spark.sql("""
SELECT count(*) AS FilasPlata, count(DISTINCT Venta_id) AS VentasUnicas,
       count_if(Monto IS NULL OR PrecioUnitario IS NULL) AS SinImporteHistorico,
       count_if(Monto <> Cantidad * PrecioUnitario) AS MontosIncorrectos
FROM comercial.plata.ventas
"""))

# COMMAND ----------

# MAGIC %sql select * from  comercial.plata.ventas
