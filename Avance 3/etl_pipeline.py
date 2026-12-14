"""
FleetLogix - Pipeline ETL Automático
Extrae de PostgreSQL, Transforma y Carga en Snowflake
Ejecución diaria automatizada
"""

import psycopg2
import snowflake.connector
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import logging
import schedule
import time
import json
import os
from dotenv import load_dotenv
from pathlib import Path
from typing import Dict, List, Tuple

# ==========================================
# 1. CARGA DE VARIABLES DE ENTORNO
# ==========================================

BASE_DIR = Path(__file__).resolve().parent
ENV_PATH = BASE_DIR / 'credenciales.env'

load_dotenv(ENV_PATH)

# Configuración de logging
LOG_PATH = BASE_DIR / 'etl_pipeline.log'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_PATH, encoding='utf-8'),
        logging.StreamHandler()
    ]
)

# Configuración de Conexiones

POSTGRES_CONFIG = {
    'host': os.getenv('PG_HOST'),
    'database': os.getenv('PG_DATABASE'),
    'user': os.getenv('PG_USER'),
    'password': os.getenv('PG_PASSWORD'),
    'port': int(os.getenv('PG_PORT'))
}


SNOWFLAKE_CONFIG = {
    'user': os.getenv('SF_USER'),
    'password': os.getenv('SF_PASSWORD'),
    'account': os.getenv('SF_ACCOUNT'),
    'warehouse': os.getenv('SF_WAREHOUSE'),
    'database': os.getenv('SF_DATABASE'),
    'schema': os.getenv('SF_SCHEMA')
}

class FleetLogixETL:

    def __init__(self):
        self.pg_conn = None
        self.sf_conn = None

        self.batch_id = int(datetime.now().timestamp())

        self.metrics = {
            'records_extracted': 0,
            'records_transformed': 0,
            'records_loaded': 0,
            'errors': 0
        }

    def connect_databases(self):
        """Establecer conexiones con PostgreSQL y Snowflake."""
        try:
            # Conexión PostgreSQL
            self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
            logging.info("Conectado a PostgreSQL")

            # Conexión Snowflake
            self.sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
            logging.info("Conectado a Snowflake")

            return True

        except Exception as e:
            logging.error(f"Error en conexión: {e}")

            # Cerrar conexiones que hayan quedado abiertas
            if self.pg_conn:
                self.pg_conn.close()
                self.pg_conn = None

            if self.sf_conn:
                self.sf_conn.close()
                self.sf_conn = None

            return False




    
    def extract_daily_data(self) -> pd.DataFrame:
        """Extraer los datos del último día disponible en PostgreSQL"""
        logging.info(" Iniciando extracción de datos...")
        
        query = """
            SELECT
                d.delivery_id,
                d.trip_id,
                d.tracking_number,
                d.customer_name,
                d.package_weight_kg,
                d.scheduled_datetime,
                d.delivered_datetime,
                d.delivery_status,
                d.recipient_signature,

                t.vehicle_id,
                t.driver_id,
                t.route_id,
                t.departure_datetime,
                t.arrival_datetime,
                t.fuel_consumed_liters,

                r.route_code,
                r.origin_city,
                r.destination_city,
                r.distance_km,
                r.estimated_duration_hours,
                r.toll_cost,

                v.license_plate,
                v.vehicle_type,
                v.capacity_kg,
                v.fuel_type,
                v.acquisition_date,
                v.status AS vehicle_status,
                m.last_maintenance_date,

                dr.employee_code,
                dr.first_name,
                dr.last_name,
                dr.license_number,
                dr.license_expiry,
                dr.phone,
                dr.hire_date,
                dr.status AS driver_status

            FROM deliveries d
            INNER JOIN trips t
                ON d.trip_id = t.trip_id
            INNER JOIN routes r
                ON t.route_id = r.route_id
            INNER JOIN vehicles v
                ON t.vehicle_id = v.vehicle_id
            INNER JOIN drivers dr
                ON t.driver_id = dr.driver_id
            LEFT JOIN (
                SELECT
                    vehicle_id,
                    MAX(maintenance_date) AS last_maintenance_date
                FROM maintenance
                GROUP BY vehicle_id
            ) m
                ON v.vehicle_id = m.vehicle_id

            WHERE d.delivered_datetime IS NOT NULL
              AND d.delivered_datetime::DATE = (
                  SELECT MAX(delivered_datetime::DATE)
                  FROM deliveries
                  WHERE delivered_datetime IS NOT NULL
              )
        """
        
        try:
            df = pd.read_sql(query, self.pg_conn)
            self.metrics['records_extracted'] = len(df)
            logging.info(f" Extraídos {len(df)} registros")
            return df
        except Exception as e:
            logging.error(f" Error en extracción: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()
    
    def transform_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """Transformar datos para el modelo dimensional"""
        logging.info(" Iniciando transformación de datos...")
        
        try:
            # Calcular métricas de tiempo en minutos enteros
            df['delivery_time_minutes'] = (
                (pd.to_datetime(df['delivered_datetime']) -
                 pd.to_datetime(df['scheduled_datetime'])).dt.total_seconds() / 60
            ).round().astype('Int64')

            df['delay_minutes'] = (
                df['delivery_time_minutes'].clip(lower=0)
            )
            
            df['is_on_time'] = df['delay_minutes'] <= 30
            
            # Calcular duración del viaje en horas
            df['trip_duration_hours'] = (
                (
                    pd.to_datetime(df['arrival_datetime']) -
                    pd.to_datetime(df['departure_datetime'])
                ).dt.total_seconds() / 3600
            ).round(2)

            # Agrupar entregas por viaje
            deliveries_per_trip = df.groupby('trip_id').size()
            df['deliveries_in_trip'] = df['trip_id'].map(deliveries_per_trip)

            # Calcular entregas por hora, evitando divisiones por cero
            df['deliveries_per_hour'] = (
                df['deliveries_in_trip'] /
                df['trip_duration_hours'].where(df['trip_duration_hours'] > 0)
            ).round(2)

            # Calcular eficiencia de combustible, evitando divisiones por cero
            df['fuel_efficiency_km_per_liter'] = (
                df['distance_km'] /
                df['fuel_consumed_liters'].where(df['fuel_consumed_liters'] > 0)
            ).round(2)
            
            # Costo estimado por entrega
            df['cost_per_delivery'] = (
                (df['fuel_consumed_liters'] * 5000 + df['toll_cost']) /
                df['deliveries_in_trip']
            ).round(2)

            # Revenue estimado (ejemplo: $20,000 base + $500 por kg)
            df['revenue_per_delivery'] = (
                20000 + df['package_weight_kg'] * 500
            ).round(2)

            # Conservar la distancia total original de la ruta
            df['route_distance_km'] = df['distance_km']

            # Distribuir distancia y combustible entre las entregas del viaje
            df['distance_km'] = (
                df['distance_km'] / df['deliveries_in_trip']
            ).round(2)

            df['fuel_consumed_liters'] = (
                df['fuel_consumed_liters'] / df['deliveries_in_trip']
            ).round(2)
            
            # Validaciones de calidad
            # Conservar entregas anticipadas y eliminar solamente tiempos inválidos
            df = df[df['delivery_time_minutes'].notna()]
            
            # No permitir pesos fuera de rango
            df = df[
                (df['package_weight_kg'] > 0) & 
                (df['package_weight_kg'] < 10000)
                ]
            
            # Manejar cambios históricos (SCD Type 2 para conductor/vehículo)
            #df['valid_from'] = pd.to_datetime(df['scheduled_datetime']).dt.date
            #df['valid_to'] = pd.to_datetime('9999-12-31')
            #df['is_current'] = True
            
            self.metrics['records_transformed'] = len(df)
            logging.info(f" Transformados {len(df)} registros")
            
            return df
            
        except Exception as e:
            logging.error(f" Error en transformación: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()
    
    def load_dimensions(self, df: pd.DataFrame):
        """Cargar o actualizar dimensiones en Snowflake"""
        logging.info(" Cargando dimensiones...")
        
        cursor = self.sf_conn.cursor()
        
        try:
            # Cargar dim_date
            # Obtener las fechas de las entregas extraídas
            dates = pd.to_datetime(
                df['scheduled_datetime'],
                errors='coerce'
            ).dropna()

            # Obtener el rango de fechas del lote
            min_date = dates.min().date()
            max_date = dates.max().date()

            # Generar todas las fechas del período
            calendar_dates = pd.date_range(
                start=min_date,
                end=max_date,
                freq='D'
            )

            # Nombres de días y meses
            day_names = [
                'lunes', 'martes', 'miércoles',
                'jueves', 'viernes', 'sábado', 'domingo'
            ]

            month_names = [
                'enero', 'febrero', 'marzo', 'abril',
                'mayo', 'junio', 'julio', 'agosto',
                'septiembre', 'octubre', 'noviembre', 'diciembre'
            ]

            for date in calendar_dates:
                current_date = date.date()
                iso_calendar = current_date.isocalendar()

                date_key = int(current_date.strftime('%Y%m%d'))
                day_of_week = current_date.weekday() + 1
                day_name = day_names[current_date.weekday()]
                day_of_month = current_date.day
                day_of_year = current_date.timetuple().tm_yday
                week_of_year = iso_calendar.week
                month_num = current_date.month
                month_name = month_names[current_date.month - 1]
                quarter = (current_date.month - 1) // 3 + 1
                year = current_date.year
                is_weekend = current_date.weekday() >= 5

                cursor.execute("""
                    MERGE INTO dim_date d
                    USING (
                        SELECT
                            %s AS date_key,
                            %s AS full_date
                    ) s
                    ON d.date_key = s.date_key

                    WHEN NOT MATCHED THEN
                        INSERT (
                            date_key,
                            full_date,
                            day_of_week,
                            day_name,
                            day_of_month,
                            day_of_year,
                            week_of_year,
                            month_num,
                            month_name,
                            quarter,
                            year,
                            is_weekend,
                            is_holiday,
                            holiday_name,
                            fiscal_quarter,
                            fiscal_year
                        )
                        VALUES (
                            %s, %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, FALSE, NULL, %s, %s
                        )
                """, (
                    date_key,
                    current_date,
                    date_key,
                    current_date,
                    day_of_week,
                    day_name,
                    day_of_month,
                    day_of_year,
                    week_of_year,
                    month_num,
                    month_name,
                    quarter,
                    year,
                    is_weekend,
                    quarter,
                    year
                ))

            # Cargar dim_time
            # Generar los 1440 minutos del día

            # Obtener los horarios que ya existen
            cursor.execute("""
                SELECT time_key
                FROM dim_time
            """)

            existing_times = {
                row[0] for row in cursor.fetchall()
            }

            # Preparar los horarios para carga masiva
            time_data = []

            for hour in range(24):
                for minute in range(60):

                    # Generar clave en formato HHMM
                    time_key = hour * 100 + minute

                    # Evitar insertar horarios existentes
                    if time_key in existing_times:
                        continue

                    # Clasificar franja horaria
                    if 0 <= hour < 6:
                        time_of_day = 'Madrugada'
                    elif 6 <= hour < 12:
                        time_of_day = 'Mañana'
                    elif 12 <= hour < 18:
                        time_of_day = 'Tarde'
                    else:
                        time_of_day = 'Noche'

                    # Determinar formato AM/PM
                    am_pm = 'AM' if hour < 12 else 'PM'
                    hour_12 = hour % 12 or 12

                    # Determinar horario comercial (08:00 a 17:59)
                    is_business_hour = 8 <= hour < 18

                    # Determinar turno
                    if 6 <= hour < 14:
                        shift = 'Turno 1'
                    elif 14 <= hour < 22:
                        shift = 'Turno 2'
                    else:
                        shift = 'Turno 3'

                    # Agregar registro a la lista
                    time_data.append((
                        time_key,
                        hour,
                        minute,
                        0,
                        time_of_day,
                        f'{hour:02d}:{minute:02d}',
                        f'{hour_12:02d}:{minute:02d} {am_pm}',
                        am_pm,
                        is_business_hour,
                        shift
                    ))

            # Insertar todos los horarios faltantes en una sola carga por lotes
            if time_data:
                cursor.executemany("""
                    INSERT INTO dim_time (
                        time_key,
                        hour,
                        minute,
                        second,
                        time_of_day,
                        hour_24,
                        hour_12,
                        am_pm,
                        is_business_hour,
                        shift
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s
                    )
                """, time_data)

            logging.info(
                f" dim_time: {len(time_data)} horarios insertados"
            )

            # Cargar dim_customer
            # Agrupar entregas por cliente y calcular sus métricas
            customers = (
                df.groupby('customer_name', as_index=False)
                .agg(
                    destination_city=('destination_city', 'first'),
                    first_delivery_date=('delivered_datetime', 'min'),
                    total_deliveries=('delivery_id', 'count')
                )
            )

            customers['first_delivery_date'] = (
                pd.to_datetime(customers['first_delivery_date']).dt.date
            )

            # Obtener la última clave utilizada
            cursor.execute("""
                SELECT COALESCE(MAX(customer_key), 0)
                FROM dim_customer
            """)

            next_customer_key = cursor.fetchone()[0] + 1

            for _, row in customers.iterrows():
                cursor.execute("""
                    MERGE INTO dim_customer c
                    USING (
                        SELECT
                            %s AS customer_key,
                            %s AS customer_name,
                            %s AS city,
                            %s AS first_delivery_date,
                            %s AS total_deliveries
                    ) s
                    ON c.customer_name = s.customer_name

                    WHEN MATCHED THEN
                        UPDATE SET
                            c.total_deliveries =
                                COALESCE(c.total_deliveries, 0) + s.total_deliveries,
                            c.first_delivery_date =
                                CASE
                                    WHEN c.first_delivery_date IS NULL
                                         OR s.first_delivery_date < c.first_delivery_date
                                    THEN s.first_delivery_date
                                    ELSE c.first_delivery_date
                                END

                    WHEN NOT MATCHED THEN
                        INSERT (
                            customer_key,
                            customer_name,
                            customer_type,
                            city,
                            first_delivery_date,
                            total_deliveries,
                            customer_category
                        )
                        VALUES (
                            s.customer_key,
                            s.customer_name,
                            'Individual',
                            s.city,
                            s.first_delivery_date,
                            s.total_deliveries,
                            'Regular'
                        )
                """, (
                    next_customer_key,
                    row['customer_name'],
                    row['destination_city'],
                    row['first_delivery_date'],
                    int(row['total_deliveries'])
                ))

                next_customer_key += 1


            # Cargar dim_vehicle con SCD Type 2

            vehicles = df[[
                'vehicle_id',
                'license_plate',
                'vehicle_type',
                'capacity_kg',
                'fuel_type',
                'acquisition_date',
                'vehicle_status',
                'last_maintenance_date'
            ]].drop_duplicates(subset=['vehicle_id'])

            cursor.execute("""
                SELECT COALESCE(MAX(vehicle_key), 0)
                FROM dim_vehicle
            """)

            next_vehicle_key = cursor.fetchone()[0] + 1
            today = datetime.now().date()

            for _, row in vehicles.iterrows():

                last_maintenance_date = (
                    None if pd.isna(row['last_maintenance_date'])
                    else row['last_maintenance_date']
                )

                vehicle_values = (
                    row['license_plate'],
                    row['vehicle_type'],
                    float(row['capacity_kg']),
                    row['fuel_type'],
                    row['acquisition_date'],
                    row['vehicle_status'],
                    last_maintenance_date
                )

                # Calcular antigüedad del vehículo en meses
                acquisition_date = pd.to_datetime(
                    vehicle_values[4]
                ).date()

                age_months = (
                    (today.year - acquisition_date.year) * 12
                    + today.month - acquisition_date.month
                )

                # Buscar la versión actual y detectar cambios
                cursor.execute("""
                    SELECT
                        vehicle_key,
                        valid_from,
                        (
                            license_plate IS DISTINCT FROM %s OR
                            vehicle_type IS DISTINCT FROM %s OR
                            capacity_kg IS DISTINCT FROM %s OR
                            fuel_type IS DISTINCT FROM %s OR
                            acquisition_date IS DISTINCT FROM %s OR
                            status IS DISTINCT FROM %s OR
                            last_maintenance_date IS DISTINCT FROM %s
                        ) AS has_changes
                    FROM dim_vehicle
                    WHERE vehicle_id = %s
                      AND is_current = TRUE
                """, (*vehicle_values, row['vehicle_id']))

                current_vehicle = cursor.fetchone()

                # Insertar la primera versión del vehículo
                if current_vehicle is None:
                    insert_vehicle = True

                else:
                    current_vehicle_key, valid_from, has_changes = current_vehicle

                    if not has_changes:
                        continue

                    # Si ya hubo una versión hoy, actualizarla
                    if valid_from == today:
                        cursor.execute("""
                            UPDATE dim_vehicle
                            SET
                                license_plate = %s,
                                vehicle_type = %s,
                                capacity_kg = %s,
                                fuel_type = %s,
                                acquisition_date = %s,
                                age_months = %s,
                                status = %s,
                                last_maintenance_date = %s
                            WHERE vehicle_key = %s
                        """, (
                            *vehicle_values[:5],
                            age_months,
                            vehicle_values[5],
                            vehicle_values[6],
                            current_vehicle_key
                        ))

                        continue

                    # Cerrar la versión anterior
                    cursor.execute("""
                        UPDATE dim_vehicle
                        SET
                            valid_to = DATEADD(day, -1, CURRENT_DATE()),
                            is_current = FALSE
                        WHERE vehicle_key = %s
                    """, (current_vehicle_key,))

                    insert_vehicle = True

                # Insertar nueva versión
                if insert_vehicle:
                    cursor.execute("""
                        INSERT INTO dim_vehicle (
                            vehicle_key,
                            vehicle_id,
                            license_plate,
                            vehicle_type,
                            capacity_kg,
                            fuel_type,
                            acquisition_date,
                            age_months,
                            status,
                            last_maintenance_date,
                            valid_from,
                            valid_to,
                            is_current
                        )
                        VALUES (
                            %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, CURRENT_DATE(),
                            DATE '9999-12-31', TRUE
                        )
                    """, (
                        next_vehicle_key,
                        row['vehicle_id'],
                        *vehicle_values[:5],
                        age_months,
                        vehicle_values[5],
                        vehicle_values[6]
                    ))

                    next_vehicle_key += 1

            # Cargar dim_driver con SCD Type 2

            drivers = df[[
                'driver_id',
                'employee_code',
                'first_name',
                'last_name',
                'license_number',
                'license_expiry',
                'phone',
                'hire_date',
                'driver_status'
            ]].drop_duplicates(subset=['driver_id'])

            # Obtener el historial de puntualidad de cada conductor
            pg_cursor = self.pg_conn.cursor()

            pg_cursor.execute("""
                SELECT
                    t.driver_id,
                    COUNT(*) AS total_deliveries,
                    SUM(
                        CASE
                            WHEN d.delivered_datetime <=
                                 d.scheduled_datetime + INTERVAL '30 minutes'
                            THEN 1
                            ELSE 0
                        END
                    ) AS on_time_deliveries
                FROM deliveries d
                INNER JOIN trips t
                    ON d.trip_id = t.trip_id
                WHERE d.delivered_datetime IS NOT NULL
                  AND d.scheduled_datetime IS NOT NULL
                GROUP BY t.driver_id
            """)

            performance_data = pg_cursor.fetchall()
            pg_cursor.close()

            # Clasificar el rendimiento histórico de cada conductor
            driver_performance = {}

            for driver_id, total, on_time in performance_data:

                on_time_percentage = (on_time / total) * 100

                if on_time_percentage >= 90:
                    performance_category = 'Alto'
                elif on_time_percentage >= 75:
                    performance_category = 'Medio'
                else:
                    performance_category = 'Bajo'

                driver_performance[driver_id] = performance_category

            # Obtener la última clave utilizada
            cursor.execute("""
                SELECT COALESCE(MAX(driver_key), 0)
                FROM dim_driver
            """)

            next_driver_key = cursor.fetchone()[0] + 1
            today = datetime.now().date()

            for _, row in drivers.iterrows():

                full_name = f"{row['first_name']} {row['last_name']}"

                # Normalizar fechas
                hire_date = pd.to_datetime(row['hire_date']).date()

                license_expiry = (
                    None if pd.isna(row['license_expiry'])
                    else pd.to_datetime(row['license_expiry']).date()
                )

                # Calcular antigüedad del conductor en meses
                experience_months = (
                    (today.year - hire_date.year) * 12
                    + today.month - hire_date.month
                )

                # Obtener categoría de rendimiento
                performance_category = driver_performance.get(
                    row['driver_id'],
                    None
                )

                driver_values = (
                    row['employee_code'],
                    full_name,
                    row['license_number'],
                    license_expiry,
                    row['phone'],
                    hire_date,
                    row['driver_status'],
                    performance_category
                )

                # Buscar la versión actual y detectar cambios
                cursor.execute("""
                    SELECT
                        driver_key,
                        valid_from,
                        (
                            employee_code IS DISTINCT FROM %s OR
                            full_name IS DISTINCT FROM %s OR
                            license_number IS DISTINCT FROM %s OR
                            license_expiry IS DISTINCT FROM %s OR
                            phone IS DISTINCT FROM %s OR
                            hire_date IS DISTINCT FROM %s OR
                            status IS DISTINCT FROM %s OR
                            performance_category IS DISTINCT FROM %s
                        ) AS has_changes
                    FROM dim_driver
                    WHERE driver_id = %s
                      AND is_current = TRUE
                """, (*driver_values, row['driver_id']))

                current_driver = cursor.fetchone()

                # Insertar la primera versión del conductor
                if current_driver is None:
                    insert_driver = True

                else:
                    current_driver_key, valid_from, has_changes = current_driver

                    if not has_changes:
                        continue

                    # Si ya hubo una versión hoy, actualizarla
                    if valid_from == today:
                        cursor.execute("""
                            UPDATE dim_driver
                            SET
                                employee_code = %s,
                                full_name = %s,
                                license_number = %s,
                                license_expiry = %s,
                                phone = %s,
                                hire_date = %s,
                                experience_months = %s,
                                status = %s,
                                performance_category = %s
                            WHERE driver_key = %s
                        """, (
                            *driver_values[:6],
                            experience_months,
                            driver_values[6],
                            driver_values[7],
                            current_driver_key
                        ))

                        continue

                    # Cerrar la versión anterior
                    cursor.execute("""
                        UPDATE dim_driver
                        SET
                            valid_to = DATEADD(day, -1, CURRENT_DATE()),
                            is_current = FALSE
                        WHERE driver_key = %s
                    """, (current_driver_key,))

                    insert_driver = True

                # Insertar nueva versión
                if insert_driver:
                    cursor.execute("""
                        INSERT INTO dim_driver (
                            driver_key,
                            driver_id,
                            employee_code,
                            full_name,
                            license_number,
                            license_expiry,
                            phone,
                            hire_date,
                            experience_months,
                            status,
                            performance_category,
                            valid_from,
                            valid_to,
                            is_current
                        )
                        VALUES (
                            %s, %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, CURRENT_DATE(),
                            DATE '9999-12-31', TRUE
                        )
                    """, (
                        next_driver_key,
                        row['driver_id'],
                        *driver_values[:6],
                        experience_months,
                        driver_values[6],
                        driver_values[7]
                    ))

                    next_driver_key += 1

             # Cargar dim_route
            routes = df[[
                'route_id',
                'route_code',
                'origin_city',
                'destination_city',
                'route_distance_km',
                'estimated_duration_hours',
                'toll_cost'
            ]].drop_duplicates(subset=['route_id'])

            # Obtener la última clave utilizada
            cursor.execute("""
                SELECT COALESCE(MAX(route_key), 0)
                FROM dim_route
            """)

            next_route_key = cursor.fetchone()[0] + 1

            for _, row in routes.iterrows():

                # Clasificar la dificultad según la distancia
                distance = float(row['route_distance_km'])

                if distance < 50:
                    difficulty_level = 'Fácil'
                elif distance <= 150:
                    difficulty_level = 'Medio'
                else:
                    difficulty_level = 'Difícil'

                cursor.execute("""
                    INSERT INTO dim_route (
                        route_key,
                        route_id,
                        route_code,
                        origin_city,
                        destination_city,
                        distance_km,
                        estimated_duration_hours,
                        toll_cost,
                        difficulty_level,
                        route_type
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                """, (
                    next_route_key,
                    row['route_id'],
                    row['route_code'],
                    row['origin_city'],
                    row['destination_city'],
                    distance,
                    row['estimated_duration_hours'],
                    row['toll_cost'],
                    difficulty_level,
                    'Interurbana'
                ))

                next_route_key += 1
            
            # Actualizar dimensiones SCD Type 2 si hay cambios
            # (Ejemplo simplificado para dim_driver)
            # cursor.execute("""
            #     UPDATE dim_driver
            #     SET valid_to = CURRENT_DATE() - 1, is_current = FALSE
            #     WHERE driver_id IN (
            #         SELECT DISTINCT driver_id
            #         FROM staging_daily_load
            #     ) AND is_current = TRUE
            # """)
            
            self.sf_conn.commit()
            logging.info(" Dimensiones actualizadas")
            return True

        except Exception as e:
            logging.error(f" Error cargando dimensiones: {e}")
            self.sf_conn.rollback()
            self.metrics['errors'] += 1
            return False
    
    def load_facts(self, df: pd.DataFrame):
        """Cargar hechos en Snowflake"""
        logging.info(" Cargando tabla de hechos...")
        
        cursor = self.sf_conn.cursor()
        
        try:
            # Recuperar claves de las dimensiones

            # dim_date: fecha completa -> date_key
            cursor.execute("""
                SELECT full_date, date_key
                FROM dim_date
            """)

            date_keys = {
                row[0]: row[1]
                for row in cursor.fetchall()
            }

            # dim_time: horarios disponibles
            cursor.execute("""
                SELECT time_key
                FROM dim_time
            """)

            time_keys = {
                row[0]
                for row in cursor.fetchall()
            }

            # dim_vehicle: vehicle_id -> vehicle_key
            cursor.execute("""
                SELECT vehicle_id, vehicle_key
                FROM dim_vehicle
                WHERE is_current = TRUE
            """)

            vehicle_keys = {
                row[0]: row[1]
                for row in cursor.fetchall()
            }

            # dim_driver: driver_id -> driver_key
            cursor.execute("""
                SELECT driver_id, driver_key
                FROM dim_driver
                WHERE is_current = TRUE
            """)

            driver_keys = {
                row[0]: row[1]
                for row in cursor.fetchall()
            }

            # dim_route: route_id -> route_key
            cursor.execute("""
                SELECT route_id, route_key
                FROM dim_route
            """)

            route_keys = {
                row[0]: row[1]
                for row in cursor.fetchall()
            }

            # dim_customer: customer_name -> customer_key
            cursor.execute("""
                SELECT customer_name, customer_key
                FROM dim_customer
            """)

            customer_keys = {
                row[0]: row[1]
                for row in cursor.fetchall()
            }

            # Preparar datos para inserción
            fact_data = []

            # Convertir valores nulos y tipos NumPy a tipos compatibles
            def clean_value(value):
                if pd.isna(value):
                    return None

                if isinstance(value, np.generic):
                    return value.item()

                return value

            for _, row in df.iterrows():

                # Convertir fechas y horarios
                scheduled_datetime = pd.to_datetime(row['scheduled_datetime'])
                delivered_datetime = pd.to_datetime(row['delivered_datetime'])

                # Obtener claves de fecha y hora
                date_key = date_keys.get(scheduled_datetime.date())

                scheduled_time_key = (
                    scheduled_datetime.hour * 100 +
                    scheduled_datetime.minute
                )

                delivered_time_key = (
                    delivered_datetime.hour * 100 +
                    delivered_datetime.minute
                )

                # Obtener claves sustitutas de las dimensiones
                vehicle_key = vehicle_keys.get(row['vehicle_id'])
                driver_key = driver_keys.get(row['driver_id'])
                route_key = route_keys.get(row['route_id'])
                customer_key = customer_keys.get(row['customer_name'])

                # Validar que existan todas las claves
                if date_key is None:
                    raise ValueError(
                        f"Fecha no encontrada en dim_date: {scheduled_datetime.date()}"
                    )

                if scheduled_time_key not in time_keys:
                    raise ValueError(
                        f"Horario programado no encontrado: {scheduled_time_key}"
                    )

                if delivered_time_key not in time_keys:
                    raise ValueError(
                        f"Horario de entrega no encontrado: {delivered_time_key}"
                    )

                if vehicle_key is None:
                    raise ValueError(
                        f"Vehículo no encontrado: {row['vehicle_id']}"
                    )

                if driver_key is None:
                    raise ValueError(
                        f"Conductor no encontrado: {row['driver_id']}"
                    )

                if route_key is None:
                    raise ValueError(
                        f"Ruta no encontrada: {row['route_id']}"
                    )

                if customer_key is None:
                    raise ValueError(
                        f"Cliente no encontrado: {row['customer_name']}"
                    )

                # Agregar registro a la tabla de hechos
                fact_row = (
                    date_key,
                    scheduled_time_key,
                    delivered_time_key,
                    vehicle_key,
                    driver_key,
                    route_key,
                    customer_key,
                    row['delivery_id'],
                    row['trip_id'],
                    row['tracking_number'],
                    row['package_weight_kg'],
                    row['distance_km'],
                    row['fuel_consumed_liters'],
                    row['delivery_time_minutes'],
                    row['delay_minutes'],
                    row['deliveries_per_hour'],
                    row['fuel_efficiency_km_per_liter'],
                    row['cost_per_delivery'],
                    row['revenue_per_delivery'],
                    row['is_on_time'],
                    False,
                    row['recipient_signature'],
                    row['delivery_status'],
                    self.batch_id
                )

                # Limpiar valores nulos y convertir tipos NumPy
                fact_data.append(
                    tuple(clean_value(value) for value in fact_row)
                )

            # Insertar en batch
            cursor.executemany("""
                INSERT INTO fact_deliveries (
                    date_key, scheduled_time_key, delivered_time_key,
                    vehicle_key, driver_key, route_key, customer_key,
                    delivery_id, trip_id, tracking_number,
                    package_weight_kg, distance_km, fuel_consumed_liters,
                    delivery_time_minutes, delay_minutes, deliveries_per_hour,
                    fuel_efficiency_km_per_liter, cost_per_delivery, revenue_per_delivery,
                    is_on_time, is_damaged, has_signature, delivery_status,
                    etl_batch_id
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, fact_data)
            
            self.sf_conn.commit()
            self.metrics['records_loaded'] = len(fact_data)
            logging.info(
                f" Cargados {len(fact_data)} registros en fact_deliveries"
            )
            return True

        except Exception as e:
            logging.error(f" Error cargando hechos: {e}")
            self.sf_conn.rollback()
            self.metrics['errors'] += 1
            return False
        
    def log_staging_load(self, start_time, end_time, status, error_message=None):
        """Registrar las métricas de ejecución del ETL en staging_daily_load."""

        if not self.sf_conn:
            logging.warning(
                "No se pudo registrar la auditoría: conexión Snowflake no disponible"
            )
            return

        duration = (end_time - start_time).total_seconds()

        audit_data = {
            'batch_id': self.batch_id,
            'status': status,
            'records_extracted': self.metrics['records_extracted'],
            'records_transformed': self.metrics['records_transformed'],
            'records_loaded': self.metrics['records_loaded'],
            'errors': self.metrics['errors'],
            'start_time': start_time.isoformat(),
            'end_time': end_time.isoformat(),
            'duration_seconds': round(duration, 2),
            'error_message': error_message
        }

        cursor = self.sf_conn.cursor()

        try:
            cursor.execute("""
                INSERT INTO staging_daily_load (raw_data)
                SELECT PARSE_JSON(%s)
            """, (json.dumps(audit_data),))

            self.sf_conn.commit()

            logging.info(
                "Auditoría registrada en staging_daily_load"
            )

        except Exception as e:
            self.sf_conn.rollback()
            logging.error(
                f"Error registrando auditoría del ETL: {e}"
            )

        finally:
            cursor.close()

    def run_etl(self):
        """Ejecutar pipeline ETL completo y registrar su auditoría."""

        start_time = datetime.now()
        status = 'fallido'
        error_message = None

        logging.info(
            f"Iniciando ETL - Batch ID: {self.batch_id}"
        )

        try:
            # Conectar a las bases de datos
            if not self.connect_databases():
                self.metrics['errors'] += 1
                error_message = 'No se pudieron establecer las conexiones'

            else:
                # Extraer datos
                df = self.extract_daily_data()

                if df.empty:
                    status = 'sin_datos'
                    logging.info(
                        "No se encontraron registros para procesar"
                    )

                else:
                    # Transformar datos
                    df_transformed = self.transform_data(df)

                    if df_transformed.empty:
                        status = 'sin_datos_transformados'
                        logging.info(
                            "No quedaron registros después de la transformación"
                        )

                    else:
                        # Cargar dimensiones
                        dimensions_loaded = self.load_dimensions(
                            df_transformed
                        )

                        facts_loaded = False

                        if dimensions_loaded:
                            # Cargar tabla de hechos
                            facts_loaded = self.load_facts(
                                df_transformed
                            )

                            if facts_loaded:
                                # Calcular totales diarios
                                self._calculate_daily_totals()
                            else:
                                error_message = (
                                    'Error durante la carga de hechos'
                                )
                        else:
                            error_message = (
                                'Error durante la carga de dimensiones'
                            )

                        # Determinar el resultado de la ejecución
                        if self.metrics['errors'] > 0:
                            status = 'completado_con_errores'
                        elif dimensions_loaded and facts_loaded:
                            status = 'completado'
                        else:
                            status = 'fallido'

                # Registrar errores detectados
                if self.metrics['errors'] > 0 and error_message is None:
                    error_message = (
                        'Se produjeron errores durante el proceso'
                    )

        except Exception as e:
            logging.error(f"Error fatal en ETL: {e}")
            self.metrics['errors'] += 1
            status = 'fallido'
            error_message = str(e)

        finally:
            # Registrar auditoría antes de cerrar las conexiones
            end_time = datetime.now()

            self.log_staging_load(
                start_time,
                end_time,
                status,
                error_message
            )

            duration = (end_time - start_time).total_seconds()

            logging.info(
                f"ETL finalizado en {duration:.2f} segundos"
            )

            logging.info(
                f"Métricas: {json.dumps(self.metrics, indent=2)}"
            )

            self.close_connections()
    
    def _calculate_daily_totals(self):
        """Pre-calcular totales para reportes rápidos"""
        cursor = self.sf_conn.cursor()

        try:
            # Crear tabla de totales si no existe
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS daily_delivery_totals (
                    date_key INT,
                    etl_batch_id INT,
                    total_deliveries INT,
                    total_revenue DECIMAL(15,2),
                    total_cost DECIMAL(15,2),
                    total_distance_km DECIMAL(15,2),
                    total_fuel_liters DECIMAL(15,2),
                    avg_delivery_time_minutes DECIMAL(10,2),
                    on_time_deliveries INT,
                    calculated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)

            # Insertar o actualizar los totales del lote
            cursor.execute("""
                MERGE INTO daily_delivery_totals AS target
                USING (
                    SELECT
                        date_key,
                        etl_batch_id,
                        COUNT(*) AS total_deliveries,
                        COALESCE(SUM(revenue_per_delivery), 0) AS total_revenue,
                        COALESCE(SUM(cost_per_delivery), 0) AS total_cost,
                        COALESCE(SUM(distance_km), 0) AS total_distance_km,
                        COALESCE(SUM(fuel_consumed_liters), 0) AS total_fuel_liters,
                        AVG(delivery_time_minutes) AS avg_delivery_time_minutes,
                        SUM(IFF(is_on_time = TRUE, 1, 0)) AS on_time_deliveries
                    FROM fact_deliveries
                    WHERE etl_batch_id = %s
                    GROUP BY date_key, etl_batch_id
                ) AS source
                ON target.date_key = source.date_key
                AND target.etl_batch_id = source.etl_batch_id

                WHEN MATCHED THEN UPDATE SET
                    total_deliveries = source.total_deliveries,
                    total_revenue = source.total_revenue,
                    total_cost = source.total_cost,
                    total_distance_km = source.total_distance_km,
                    total_fuel_liters = source.total_fuel_liters,
                    avg_delivery_time_minutes = source.avg_delivery_time_minutes,
                    on_time_deliveries = source.on_time_deliveries,
                    calculated_at = CURRENT_TIMESTAMP()

                WHEN NOT MATCHED THEN INSERT (
                    date_key,
                    etl_batch_id,
                    total_deliveries,
                    total_revenue,
                    total_cost,
                    total_distance_km,
                    total_fuel_liters,
                    avg_delivery_time_minutes,
                    on_time_deliveries
                )
                VALUES (
                    source.date_key,
                    source.etl_batch_id,
                    source.total_deliveries,
                    source.total_revenue,
                    source.total_cost,
                    source.total_distance_km,
                    source.total_fuel_liters,
                    source.avg_delivery_time_minutes,
                    source.on_time_deliveries
                )
            """, (self.batch_id,))

            self.sf_conn.commit()
            logging.info(" Totales diarios calculados")

        except Exception as e:
            logging.error(f" Error calculando totales: {e}")
            self.sf_conn.rollback()
    
    def close_connections(self):
        """Cerrar conexiones a bases de datos"""
        if self.pg_conn:
            self.pg_conn.close()
        if self.sf_conn:
            self.sf_conn.close()
        logging.info(" Conexiones cerradas")

def job():
    """Función para programar con schedule"""
    etl = FleetLogixETL()
    etl.run_etl()

def main():
    """Función principal - Automatización diaria"""
    logging.info(" Pipeline ETL FleetLogix iniciado")
    
    # Programar ejecución diaria a las 2:00 AM
    schedule.every().day.at("02:00").do(job)
    
    logging.info(" ETL programado para ejecutarse diariamente a las 2:00 AM")
    logging.info("Presiona Ctrl+C para detener")
    
    # Ejecutar una vez al inicio (para pruebas)
    job()
    
    # Loop infinito esperando la hora programada
    while True:
        schedule.run_pending()
        time.sleep(60)  # Verificar cada minuto
 

if __name__ == "__main__":
    main()
