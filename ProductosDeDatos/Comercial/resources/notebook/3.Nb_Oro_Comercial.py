# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 3.6 · Oro comercial
# MAGIC
# MAGIC Cada ejecución reconstruye las cuatro tablas desde **comercial.plata** con **CREATE OR REPLACE TABLE … AS SELECT**. Si Plata no cambia, los resultados se mantienen.
# MAGIC
# MAGIC La ciudad de la venta corresponde a la fecha de compra. El ranking de clientes usa la ciudad vigente.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Ventas diarias y monto acumulado en orden de fecha
# MAGIC SET TIME ZONE 'America/Bogota';
# MAGIC
# MAGIC CREATE OR REPLACE TABLE comercial.oro.ventas_diarias AS
# MAGIC WITH diario AS (
# MAGIC     SELECT DATE(Fecha_venta) AS Fecha,
# MAGIC            COUNT(*) AS Ventas,
# MAGIC            SUM(Cantidad) AS Unidades,
# MAGIC            SUM(Monto) AS MontoTotal,
# MAGIC            ROUND(AVG(Monto), 2) AS TicketPromedio
# MAGIC     FROM comercial.plata.ventas
# MAGIC     GROUP BY DATE(Fecha_venta)
# MAGIC )
# MAGIC SELECT diario.*,
# MAGIC        SUM(MontoTotal) OVER (ORDER BY Fecha) AS MontoAcumulado
# MAGIC FROM diario;
# MAGIC
# MAGIC SELECT * FROM comercial.oro.ventas_diarias ORDER BY Fecha;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2. Plata ya unió cada venta con la ciudad vigente en esa fecha.
# MAGIC CREATE OR REPLACE TABLE comercial.oro.ventas_por_ciudad AS
# MAGIC WITH ciudades AS (
# MAGIC     SELECT Ciudad, SUM(Monto) AS Monto
# MAGIC     FROM comercial.plata.ventas
# MAGIC     GROUP BY Ciudad
# MAGIC )
# MAGIC SELECT Ciudad, Monto,
# MAGIC        ROUND(100 * Monto / NULLIF(SUM(Monto) OVER (), 0), 2) AS ParticipacionPct
# MAGIC FROM ciudades;
# MAGIC
# MAGIC SELECT * FROM comercial.oro.ventas_por_ciudad ORDER BY Monto DESC, Ciudad;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3. Los productos con el mismo monto comparten puesto.
# MAGIC CREATE OR REPLACE TABLE comercial.oro.ranking_productos AS
# MAGIC WITH productos AS (
# MAGIC     SELECT Producto_id, SUM(Cantidad) AS Unidades, SUM(Monto) AS Monto
# MAGIC     FROM comercial.plata.ventas
# MAGIC     GROUP BY Producto_id
# MAGIC )
# MAGIC SELECT Producto_id, Unidades, Monto,
# MAGIC        DENSE_RANK() OVER (ORDER BY Monto DESC) AS Puesto
# MAGIC FROM productos;
# MAGIC
# MAGIC SELECT * FROM comercial.oro.ranking_productos ORDER BY Puesto, Producto_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4. Plata contiene una fila vigente por cliente.
# MAGIC -- Incluimos clientes sin compras y desempatamos por identificador.
# MAGIC CREATE OR REPLACE TABLE comercial.oro.clientes_top AS
# MAGIC WITH compras AS (
# MAGIC     SELECT Cliente_id, COUNT(*) AS Compras, SUM(Monto) AS Monto
# MAGIC     FROM comercial.plata.ventas
# MAGIC     GROUP BY Cliente_id
# MAGIC )
# MAGIC SELECT c.Cliente_id, c.Nombre, c.Ciudad,
# MAGIC        COALESCE(v.Compras, 0) AS Compras,
# MAGIC        COALESCE(v.Monto, 0) AS Monto,
# MAGIC        ROW_NUMBER() OVER (
# MAGIC            PARTITION BY c.Ciudad
# MAGIC            ORDER BY COALESCE(v.Monto, 0) DESC, c.Cliente_id
# MAGIC        ) AS Puesto
# MAGIC FROM comercial.plata.clientes c
# MAGIC LEFT JOIN compras v ON c.Cliente_id = v.Cliente_id;
# MAGIC
# MAGIC SELECT * FROM comercial.oro.clientes_top ORDER BY Ciudad, Puesto;
