# FleetLogix \| Data Engineering & Cloud Analytics

Proyecto de ingeniería de datos: FleetLogix simula la infraestructura de datos
de una empresa de logística y transporte de última milla
 que opera en cinco ciudades de Colombia: Bogotá, Medellín,
Cali, Barranquilla y Cartagena.

El proyecto integra una base de datos operacional en PostgreSQL,
generación masiva de datos sintéticos con Python, infraestructura cloud
mediante servicios de AWS y un Data Warehouse dimensional en Snowflake.
También incorpora procesos ETL para transformar y cargar información
destinada al análisis de las operaciones.

------------------------------------------------------------------------

## Objetivos del proyecto

-   Diseñar e implementar una base de datos relacional para administrar
    la operación logística.
-   Generar un conjunto de datos sintéticos de volumen significativo,
    respetando relaciones y reglas de negocio.
-   Optimizar consultas SQL mediante la incorporacion de indices
-   Incorporar servicios cloud de AWS para almacenamiento, consultas
    operativas, ejecución de lógica serverless y notificaciones.
-   Preparar la migración de PostgreSQL local hacia Amazon RDS.
-   Diseñar un modelo dimensional en Snowflake.
-   Desarrollar un pipeline ETL en Python para integrar y transformar
    los datos operacionales.
-   Facilitar el análisis de entregas, vehículos, conductores, rutas y
    mantenimiento.

## Arquitectura general

La solución se organiza en cuatro bloques principales:

``` text
                 FLEETLOGIX
                      |
        +-------------+-------------+
        |                           |
  PostgreSQL                   Infraestructura AWS
  Base operacional             Servicios cloud
        |                           |
  Generación de datos          RDS - PostgreSQL
  Python                       S3 - Archivos e históricos
        |                      DynamoDB - Datos operativos
        |                      Lambda - Lógica serverless
        |                      SNS - Notificaciones
        |                      IAM - Permisos
        |                           |
        +-------------+-------------+
                      |
                Pipeline ETL
                  Python
                      |
                 Snowflake
               Data Warehouse
                      |
             Modelo dimensional
             y análisis de datos
```

------------------------------------------------------------------------

## 1. Base de datos operacional: PostgreSQL

La base operacional representa las principales entidades del negocio
logístico y está compuesta por seis tablas relacionadas:

  Tabla           Descripción
  --------------- ----------------------------------------------------
  `vehicles`      Vehículos que integran la flota.
  `drivers`       Conductores asignados a las operaciones.
  `routes`        Rutas entre las ciudades contempladas.
  `trips`         Viajes realizados por los vehículos y conductores.
  `deliveries`    Entregas asociadas a los viajes.
  `maintenance`   Registros de mantenimiento de los vehículos.

El esquema relacional incorpora claves primarias, claves foráneas e
índices para organizar la información y mantener la integridad
referencial.

### Generación de datos sintéticos

Se desarrolló un generador en Python para poblar las tablas con datos de
prueba a gran escala.

La generación contempla el orden de inserción necesario para respetar
las relaciones entre tablas y utiliza reglas de negocio para producir
información coherente.

**Archivos principales:**

-   `fleetlogix_db_schema`: creación del esquema relacional y
    consultas de verificación.
-   `01_data_generation.py`: generación y carga de datos sintéticos.

------------------------------------------------------------------------

## 2. Infraestructura cloud: AWS

Se incorporaron servicios administrados de Amazon Web Services para
ampliar la arquitectura operacional y contemplar almacenamiento,
procesamiento y notificaciones en la nube.

### Servicios utilizados

  -----------------------------------------------------------------------
  Servicio                            Responsabilidad dentro de
                                      FleetLogix
  ----------------------------------- -----------------------------------
  **Amazon RDS (PostgreSQL)**         Alojar una instancia PostgreSQL
                                      administrada y recibir la base
                                      migrada desde el entorno local.

  **Amazon S3**                       Almacenar datos y archivos
                                      históricos, procesados, backups y
                                      logs.

  **Amazon DynamoDB**                 Almacenar información operativa de
                                      acceso directo.

  **AWS Lambda**                      Ejecutar funciones de negocio bajo
                                      demanda.

  **Amazon SNS**                      Publicar notificaciones
                                      relacionadas con desvíos de ruta.

  **AWS IAM**                         Administrar roles y permisos de
                                      acceso a los recursos.
  -----------------------------------------------------------------------

## 3. Data Warehouse: Snowflake

Para el análisis de la operación se diseñó un modelo dimensional en
Snowflake, separado de la base operacional.

### Modelo dimensional

El modelo contempla las siguientes dimensiones:

-   `dim_date`
-   `dim_time`
-   `dim_vehicle`
-   `dim_driver`
-   `dim_route`
-   `dim_customer`

La tabla de hechos principal es:

-   `fact_deliveries`

El diseño incorpora atributos de vigencia para implementar historización
de cambios mediante Slowly Changing Dimension Type 2 (SCD Type 2) en las
dimensiones de vehículos y conductores.

**Archivo principal:**

-   `A3-04_dimensional_model.sql`: creación del modelo dimensional y
    objetos asociados en Snowflake.

------------------------------------------------------------------------

## 4. Pipeline ETL: PostgreSQL → Snowflake

Se desarrolló un pipeline en Python para extraer información de
PostgreSQL, transformarla y cargarla en Snowflake.

### Extracción

El proceso obtiene la información del último día disponible de entregas
y consulta datos relacionados mediante uniones entre las tablas
operacionales

### Transformación

Durante el procesamiento se calculan y derivan métricas operativas

Además, se aplican filtros para descartar tiempos inválidos y valores de
peso fuera de los rangos definidos.

### Carga

La información transformada se carga en las dimensiones y en la tabla de
hechos de Snowflake.

**Archivo principal:**

-   `etl_pipeline.py`: implementación del pipeline ETL
    entre PostgreSQL y Snowflake.

------------------------------------------------------------------------

## Tecnologías y herramientas

  -----------------------------------------------------------------------
  Tecnología                          Uso
  ----------------------------------- -----------------------------------
  Python                              Generación de datos, procesamiento
                                      y ETL.

  PostgreSQL                          Base de datos relacional
                                      operacional.

  Snowflake                           Data Warehouse analítico.

  AWS                                 Infraestructura cloud y servicios
                                      administrados.

  Boto3                               Interacción con las API de AWS
                                      desde Python.

  Psycopg2                            Conexión y operaciones con
                                      PostgreSQL.

  Snowflake Connector for Python      Conexión y carga de información en
                                      Snowflake.

  Pandas y NumPy                      Manipulación y transformación de
                                      datos.

  Faker                               Generación de datos sintéticos.

  tqdm y logging                      Seguimiento y registro de procesos.

  DBeaver                             Administración y consulta de bases
                                      de datos.

  Git y GitHub                        Control de versiones y
                                      documentación del proyecto.
  -----------------------------------------------------------------------