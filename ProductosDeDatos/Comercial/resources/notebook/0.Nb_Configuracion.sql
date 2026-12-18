-- Databricks notebook source
-- MAGIC  
-- MAGIC %md
-- MAGIC # Configuracion
-- MAGIC Definir las rutas de entrada, el catálogo y los esquemas de Comercial.

-- COMMAND ----------

-- MAGIC  
-- MAGIC %md
-- MAGIC # Lab 1 · Notebook 0 — Configuración: fuente externa y lakehouse
-- MAGIC **Curso:** Ingeniería de Datos e IA con Databricks · **Clase 05:** ETL con Spark SQL y PySpark · **Producto de datos:** Clientes
-- MAGIC
-- MAGIC Este notebook crea los **contenedores** del lab. Se ejecuta **una sola vez** (si lo vuelves a ejecutar no pasa nada:
-- MAGIC todo usa `IF NOT EXISTS`).
-- MAGIC
-- MAGIC El escenario: un **sistema externo** (el CRM de la empresa) nos deja un archivo de clientes. Nosotros **consumimos**
-- MAGIC esa fuente y construimos un **lakehouse** con sus tres capas:
-- MAGIC
-- MAGIC ```
-- MAGIC   FUENTE EXTERNA                          LAKEHOUSE DEL PRODUCTO CLIENTES
-- MAGIC   catálogo externo                        catálogo clientes
-- MAGIC ┌───────────────────────────┐        ┌──────────────────────────────────────────────────┐
-- MAGIC │ sistema_origen            │        │  bronce          plata            oro            │
-- MAGIC │   └─ volumen archivos     │ ─────► │  datos crudos ─► datos limpios ─► datos listos   │
-- MAGIC │        └─ clientes.csv    │        │  (tal cual)      (validados)      para consumir  │
-- MAGIC └───────────────────────────┘        └──────────────────────────────────────────────────┘
-- MAGIC ```
-- MAGIC
-- MAGIC | Catálogo | Schema | Objetos | Qué representa |
-- MAGIC |---|---|---|---|
-- MAGIC | `externo` | `sistema_origen` | volumen `archivos` con `clientes.csv` | La **fuente externa**: archivos que entrega otro sistema. No es parte del lakehouse |
-- MAGIC | `clientes` | `bronce` | tabla `clientes` | Capa Bronce: los datos **tal como llegan** |
-- MAGIC | `clientes` | `plata` | tabla `clientes` | Capa Plata: datos **limpios y validados** |
-- MAGIC | `clientes` | `oro` | `dim_clientes` y resúmenes | Capa Oro: datos **refinados, listos para consumir** |
-- MAGIC
-- MAGIC **¿Por qué separarlos?** La fuente externa y el lakehouse tienen **dueños distintos**: el equipo del sistema origen
-- MAGIC deja archivos en `externo`; el equipo de datos es dueño de `clientes` y de sus tres capas. Así los permisos son
-- MAGIC claros (el ETL solo **lee** de `externo`) y el producto de datos Clientes queda completo en **un solo catálogo**.
-- MAGIC
-- MAGIC > En un proyecto real, `externo` apuntaría a un **Azure Data Lake** o un **Blob Storage** de la empresa (con una
-- MAGIC > *external location* de Unity Catalog). Aquí lo simulamos con un volumen para poder trabajar en Free Edition.
-- MAGIC
-- MAGIC **Orden de ejecución del lab:** `0.Nb_Configuracion` → `1.Nb_Bronce_Clientes` → `2.Nb_Plata_Clientes` → `3.Nb_Oro_Clientes`.
-- MAGIC
-- MAGIC **Antes de empezar:** pulsa **Connect** y elige **Serverless**. Ejecuta las celdas en orden con **Shift + Enter**.
-- MAGIC
-- MAGIC Fuentes oficiales: [Medallion architecture](https://learn.microsoft.com/azure/databricks/lakehouse/medallion) ·
-- MAGIC [CREATE CATALOG](https://learn.microsoft.com/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-catalog) ·
-- MAGIC [CREATE SCHEMA](https://learn.microsoft.com/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-schema) ·
-- MAGIC [CREATE VOLUME](https://learn.microsoft.com/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-volume) ·
-- MAGIC [External locations](https://learn.microsoft.com/azure/databricks/connect/unity-catalog/cloud-storage/external-locations).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Catálogo comercial
-- MAGIC Schemas
-- MAGIC landing , 
-- MAGIC bronce , 
-- MAGIC plata , 
-- MAGIC oro
-- MAGIC Volumen de llegada
-- MAGIC comercial.landing.archivos , con las carpetas 
-- MAGIC clientes/ , 
-- MAGIC productos/ y 
-- MAGIC ventas/

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS comercial
  COMMENT 'Fuentes externas al lakehouse: archivos que entregan otros sistemas';


CREATE SCHEMA IF NOT EXISTS comercial.landing
  COMMENT 'landing';

CREATE SCHEMA IF NOT EXISTS comercial.bronce
  COMMENT 'Sistema bronce';

CREATE SCHEMA IF NOT EXISTS comercial.plata
  COMMENT 'Sistema plata';

CREATE SCHEMA IF NOT EXISTS comercial.oro
  COMMENT 'Sistema oro';

CREATE VOLUME IF NOT EXISTS comercial.landing.archivos
  COMMENT 'Zona de llegada de los archivos del sistema origen';

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS clientes
  COMMENT 'Lakehouse del producto de datos Clientes (arquitectura medallón)';
CREATE SCHEMA IF NOT EXISTS clientes.bronce COMMENT 'Capa Bronce: datos crudos, tal como llegan de la fuente externa';
CREATE SCHEMA IF NOT EXISTS clientes.plata  COMMENT 'Capa Plata: datos limpios, validados y sin duplicados';
CREATE SCHEMA IF NOT EXISTS clientes.oro    COMMENT 'Capa Oro: datos refinados y listos para el consumo del negocio';
