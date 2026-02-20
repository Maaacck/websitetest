import os
import sdnotify
import sys
import time
import logging
import re
import ast
import requests
import signal
import atexit
from datetime import datetime, timedelta
import multiprocessing
from logging.handlers import RotatingFileHandler
from typing import Any, List, Dict, Tuple, Optional, Union
import numpy as np
import pandas as pd
from filelock import FileLock # Assuming this is used and available if needed

# --- MySQL specific imports for direct DB access ---
import mysql.connector
from mysql.connector import Error as MySQLError

import pytz
from dotenv import load_dotenv
from email.message import EmailMessage
from twilio.rest import Client
import smtplib

# --- Machine Learning Imports ---
import joblib
from sklearn.ensemble import RandomForestRegressor, GradientBoostingRegressor, HistGradientBoostingRegressor
from sklearn.linear_model import Ridge
from sklearn.neighbors import KNeighborsRegressor
from sklearn.svm import SVR
from sklearn.neural_network import MLPRegressor
from sklearn.metrics import mean_absolute_error, r2_score, mean_squared_error, root_mean_squared_error
from sklearn.preprocessing import StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.pipeline import make_pipeline
from sklearn.decomposition import PCA
from sklearn.model_selection import train_test_split
import optuna

# --- SINGLE, CORRECT DJANGO SETUP BLOCK ---
# This block sets up Django so you can use its ORM (models) in this script.
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = script_dir
sys.path.insert(0, project_root)
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'app.settings')
import django
django.setup()

# --- Now, import your Django models or other Django-related modules ---
# These imports must come *after* django.setup()
from django.contrib.auth.models import User, Group
from base.models import AlertEvent, StaticThreshold, SensorDetails, MovingThreshold, AdvancedAlert
from django.db import transaction, connections # This line is correct
from django.utils import timezone
from django.db.models import fields as django_fields


logger = logging.getLogger(__name__)

TIMEZONE_CHOICES = [(tz, tz) for tz in pytz.common_timezones]
TIMEZONE_CHOICES = sorted(TIMEZONE_CHOICES)

# This COL dictionary maps the 'user-facing' or 'abstract' sensor type
# to the **EXACT MySQL table column name** (which are the MMW variable codes
# or PurpleAir mapped names, as used by get_creek_data.py for writing).
# This is what will be used when querying the MySQL tables.
COL = {
    "temperature": "Meter_Hydros21_Temp", # MMW exact variable code
    "conductivity": "Meter_Hydros21_Cond", # MMW exact variable code
    "depth": "Meter_Hydros21_Depth",     # MMW exact variable code
    "TE_TR-525USW": "TE_TR-525USW_Precip_5minTotal",
    "Sensirion_SHT40_Humidity": "Sensirion_SHT40_Humidity",
    "Sensirion_SHT40_Temperature": "Sensirion_SHT40_Temperature",
    "AOSong_AM2315C_Temp": "AOSong_AM2315C_Temp",
    "AOSong_AM2315C_Humidity": "AOSong_AM2315C_Humidity",
    "PurpleAir_PM1_0_ATM": "PurpleAir_PM1_0_ATM",
    "PurpleAir_PM2_5_ATM": "PurpleAir_PM2_5_ATM",
    "PurpleAir_PM10_0_ATM": "PurpleAir_PM10_0_ATM",
    "PurpleAir_PM1_0_CF1": "PurpleAir_PM1_0_CF1",
    "PurpleAir_PM2_5_CF1": "PurpleAir_PM2_5_CF1",
    "PurpleAir_PM10_0_CF1": "PurpleAir_PM10_0_CF1",
    "PurpleAir_PM2_5_ALT": "PurpleAir_PM2_5_ALT",
    "PurpleAir_Temperature_C": "PurpleAir_Temperature_C",
    "PurpleAir_Humidity_Percent": "PurpleAir_Humidity_Percent",
    "PurpleAir_Pressure_mbar": "PurpleAir_Pressure_mbar",
    "PurpleAir_VOC": "PurpleAir_VOC",
    "EnviroDIY_Mayfly_Batt": "EnviroDIY_Mayfly_Batt",
    # These are names for weather data fields, NOT fields from sensor tables.
    "temp_c": "temp_c",
    "humidity": "humidity",
    "rain_mm": "rain_mm",
    "wind_kph": "wind_kph",
    "pressure_mb": "pressure_mb",
    "cloud_percent": "cloud_percent",
}

MODEL_CHOICES = [
    ('RandomForest', 'Random Forest'),
    ('GradientBoosting', 'Gradient Boosting'),
    ('HistGradientBoosting', 'Hist Gradient Boosting'),
    ('Ridge', 'Ridge Regression'),
    ('KNN', 'K-Nearest Neighbors'),
    ('SVR', 'Support Vector Regressor'),
    ('MLP', 'Multi-layer Perceptron'),
    ('best', 'Auto-select Best Model'),
]

## 0. BOOT & GLOBALS

load_dotenv()

# --- ADDED: Debugging .env variable loading for MySQL ---
# Set logger to DEBUG temporarily if you need to see these in console
_initial_log_level = logger.level # Store original level
logger.setLevel(logging.DEBUG) # Set to DEBUG to ensure these specific logs are visible
logger.info(f"DEBUG: Attempting to load .env variables.")
MYSQL_HOST_DEBUG = os.getenv("MYSQL_HOST")
# CORRECTED: Use your .env variable names
MYSQL_USER_DEBUG = os.getenv("MYSQL_DATABASE_USER")
MYSQL_PASSWORD_DEBUG = os.getenv("MYSQL_DATABASE_PASSWORD")
MYSQL_DATABASE_DEBUG = os.getenv("MYSQL_DATABASE_NAME") # Corrected from "MYSQL_DATABASE"
logger.info(f"DEBUG: MYSQL_HOST: {MYSQL_HOST_DEBUG}")
logger.info(f"DEBUG: MYSQL_USER: {MYSQL_USER_DEBUG}")
logger.info(f"DEBUG: MYSQL_PASSWORD (masked): {'*' * len(MYSQL_PASSWORD_DEBUG) if MYSQL_PASSWORD_DEBUG else 'None'} ")
logger.info(f"DEBUG: MYSQL_DATABASE: {MYSQL_DATABASE_DEBUG}")
logger.setLevel(_initial_log_level) # Revert to original level
# --- END ADDED DEBUGGING ---

LOG_FILE = "email_alerts.log"

# --- Logging Configuration ---
if not logging.getLogger().hasHandlers():
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO) # Keep INFO for general logs, unless you need verbose output
    formatter = logging.Formatter("%(asctime)s [%(levelname)s] - %(process)d - %(filename)s:%(lineno)d - %(message)s")

    file_handler = RotatingFileHandler(LOG_FILE, maxBytes=1_000_000, backupCount=3)
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)
    root_logger.addHandler(file_handler)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(logging.INFO)
    stream_handler.setFormatter(formatter)
    root_logger.addHandler(stream_handler)
logger = logging.getLogger(__name__)


POOL_SIZE = int(os.getenv("ALERT_POOL_SIZE", 2))
SLEEP = 20
ALERT_POOL = None
WEATHER_API_KEY = os.getenv("WEATHER_API_KEY")
if not WEATHER_API_KEY:
    logger.warning("WEATHER_API_KEY not found in environment variables. Rain checking will be disabled.")

MODELS_DIR = os.path.join(script_dir, 'ml_models')
os.makedirs(MODELS_DIR, exist_ok=True)

MODEL_CLASSES = {
    'RandomForest': RandomForestRegressor,
    'GradientBoosting': GradientBoostingRegressor,
    'Ridge': Ridge,
    'KNN': KNeighborsRegressor,
    'SVR': SVR,
    'MLP': MLPRegressor,
    'HistGradientBoosting': HistGradientBoostingRegressor,
}

## 1. CONSTANTS & VALIDATION

INPUT_LIMITS = {
    "site_name": 100,
    "sensor_type": 50,
    "email": 255,
    "city": 100,
    "title": 100,
    "url": 2083,
    "phone": 20,
    "zipcode": 10
}
EMAIL_RE = re.compile(r"^[\w.+%-]+@[\w.-]+\.[A-Za-z]{2,}$")
VALID_RANGES = {
    "temperature": dict(unit="°C"),
    "conductivity": dict(unit="µS/cm"),
    "depth": dict(unit="mm"),
    "TE_TR-525USW": dict(unit="mm"),
    "Sensirion_SHT40_Humidity": dict(unit="%"),
    "Sensirion_SHT40_Temperature": dict(unit="°C"),
    "AOSong_AM2315C_Temp": dict(unit="°C"),
    "AOSong_AM2315C_Humidity": dict(unit="%"),
    "PurpleAir_PM1_0_ATM": dict(unit="µg/m³"),
    "PurpleAir_PM2_5_ATM": dict(unit="µg/m³"),
    "PurpleAir_PM10_0_ATM": dict(unit="µg/m³"),
    "PurpleAir_PM1_0_CF1": dict(unit="µg/m³"),
    "PurpleAir_PM2_5_CF1": dict(unit="µg/m³"),
    "PurpleAir_PM10_0_CF1": dict(unit="µg/m³"),
    "PurpleAir_PM2_5_ALT": dict(unit="µg/m³"),
    "PurpleAir_Temperature_C": dict(unit="°C"),
    "PurpleAir_Humidity_Percent": dict(unit="%"),
    "PurpleAir_Pressure_mbar": dict(unit="mbar"),
    "PurpleAir_VOC": dict(unit="IAQ units"),
    "EnviroDIY_Mayfly_Batt": dict(unit="V")
}
UNIT = lambda k: VALID_RANGES.get(k, {}).get("unit", "")

class V:
    @staticmethod
    def s(x: Any, field: str) -> str:
        if not isinstance(x, str):
            logger.warning(f"Validation failed for field '{field}': Input is not a string. Type: {type(x)}")
            raise ValueError(f"invalid {field}: expected string, got {type(x).__name__}")
        if field in INPUT_LIMITS and len(x) > INPUT_LIMITS[field]:
            logger.warning(f"Validation failed for field '{field}': Input length {len(x)} exceeds limit {INPUT_LIMITS[field]}. Value: '{x}'")
            raise ValueError(f"invalid {field}: length exceeds limit")
        logger.debug(f"Validation successful for field '{field}'. Value: '{x.strip()}'")
        return x.strip()

    @staticmethod
    def email_list(raw: str) -> List[str]:
        emails = []
        if not isinstance(raw, str):
            logger.info(f"Email list input is not a string: {raw}. Returning empty list.")
            return []
        for e in raw.split(","):
            stripped_e = e.strip()
            if EMAIL_RE.match(stripped_e):
                emails.append(stripped_e)
            elif stripped_e:
                logger.warning(f"Invalid email format skipped: '{stripped_e}'")
        logger.info(f"Processed email list. Valid emails found: {len(emails)}")
        return emails

    @staticmethod
    def phone_list(raw: str) -> List[str]:
        processed_phones = []
        if not isinstance(raw, str):
            logger.info(f"Phone list input is not a string: {raw}. Returning empty list.")
            return []
        for p in raw.split(","):
            stripped_p = p.strip()
            if stripped_p:
                phone_without_hyphens = re.sub(r'\D', '', stripped_p)
                if phone_without_hyphens:
                    processed_phones.append(phone_without_hyphens)
                    logger.debug(f"Phone number processed: '{stripped_p}' -> '{phone_without_hyphens}'")
        logger.info(f"Processed phone list. Valid phone numbers found: {len(processed_phones)}")
        return processed_phones

def _sanitize_feature_name_input(name: Any) -> str:
    """Ensures a feature name input is a clean, Python-friendly string."""
    if not isinstance(name, str):
        name = str(name)
    cleaned = name.strip().replace('"', '').replace("'", '')
    cleaned = re.sub(r'[^a-zA-Z0-9_]', '_', cleaned)
    cleaned = re.sub(r'__+', '_', cleaned)
    cleaned = cleaned.strip('_')
    return cleaned

## 1.5 WEATHER DATA FUNCTIONS

def get_weather_data(current_time_user_tz: datetime, location_query: str, api_key: str) -> pd.DataFrame:
    """
    Fetches historical and forecast weather data (temperature, humidity, precipitation) from WeatherAPI.
    location_query: string, name of the city or zipcode.
    api_key: string, WeatherAPI key.
    """
    max_retries = 3
    retry_count = 0
    logger.info(f"Attempting to get weather data for location: '{location_query}' relative to {current_time_user_tz.strftime('%Y-%m-%d %H:%M %Z')}")

    if not api_key:
        logger.error("WEATHER_API_KEY missing. Cannot fetch weather data.")
        return pd.DataFrame()

    while retry_count < max_retries:
        try:
            all_hourly_data = []

            for i in range(3, 0, -1): # Fetch 3 days of historical data
                hist_date = current_time_user_tz - timedelta(days=i)
                hist_date_str = hist_date.strftime('%Y-%m-%d')
                history_url = f'https://api.weatherapi.com/v1/history.json?key={api_key}&q={requests.utils.quote(location_query)}&dt={hist_date_str}'
                logger.debug(f"Fetching historical weather: {history_url}")
                history_response = requests.get(history_url, timeout=15)
                history_response.raise_for_status()
                history_data = history_response.json()

                for day_data in history_data.get('forecast', {}).get('forecastday', []):
                    for hour_data in day_data.get('hour', []):
                        dt_obj_utc = datetime.fromtimestamp(hour_data['time_epoch'], pytz.utc)
                        all_hourly_data.append({
                            'Time': dt_obj_utc,
                            'Precipitation_mm': hour_data.get('precip_mm', 0.0),
                            'Temperature_C': hour_data.get('temp_c', np.nan),
                            'Humidity_Percent': hour_data.get('humidity', np.nan),
                            'WindSpeed_kph': hour_data.get('wind_kph', np.nan),
                            'Pressure_mb': hour_data.get('pressure_mb', np.nan),
                            'Cloud_Percent': hour_data.get('cloud', np.nan)
                        })
            
            # Fetch 2 days of forecast data (current day + next day)
            forecast_url = f'https://api.weatherapi.com/v1/forecast.json?key={api_key}&q={requests.utils.quote(location_query)}&days=2'
            logger.debug(f"Fetching forecast weather: {forecast_url}")
            forecast_response = requests.get(forecast_url, timeout=15)
            forecast_response.raise_for_status()
            forecast_data = forecast_response.json()

            for day_data in forecast_data.get('forecast', {}).get('forecastday', []):
                for hour_data in day_data.get('hour', []):
                    dt_obj_utc = datetime.fromtimestamp(hour_data['time_epoch'], pytz.utc)
                    all_hourly_data.append({
                        'Time': dt_obj_utc,
                        'Precipitation_mm': hour_data.get('precip_mm', 0.0),
                        'Temperature_C': hour_data.get('temp_c', np.nan),
                        'Humidity_Percent': hour_data.get('humidity', np.nan),
                        'WindSpeed_kph': hour_data.get('wind_kph', np.nan),
                        'Pressure_mb': hour_data.get('pressure_mb', np.nan),
                        'Cloud_Percent': hour_data.get('cloud', np.nan)
                    })

            if not all_hourly_data:
                logger.warning(f"No hourly weather data found for location '{location_query}'.")
                return pd.DataFrame()

            df = pd.DataFrame(all_hourly_data)
            df.drop_duplicates(subset=['Time'], keep='first', inplace=True)
            df.sort_values(by='Time', inplace=True)
            df.reset_index(drop=True, inplace=True)
            
            df.rename(columns={
                'Precipitation_mm': 'rain_mm',
                'Temperature_C': 'temp_c',
                'Humidity_Percent': 'humidity',
                'WindSpeed_kph': 'wind_kph',
                'Pressure_mb': 'pressure_mb',
                'Cloud_Percent': 'cloud_percent'
            }, inplace=True)
            
            logger.info(f"Successfully fetched {len(df)} hourly weather data points for '{location_query}'.")
            return df

        except requests.exceptions.RequestException as e:
            logger.error(f"Error getting weather data for '{location_query}' (attempt {retry_count + 1}/{max_retries}): {e}", exc_info=True)
            retry_count += 1
            if retry_count < max_retries:
                time.sleep(5)
            else:
                return pd.DataFrame()
        except Exception as e_gen:
            logger.error(f"Unexpected error processing weather data for '{location_query}' (attempt 2/3): {e_gen}", exc_info=True)
            retry_count += 1
            if retry_count < max_retries:
                time.sleep(5)
            else:
                return pd.DataFrame()
    return pd.DataFrame()


def get_time_since_last_rain(rain_df: pd.DataFrame, current_time_utc: datetime) -> Optional[timedelta]:
    """
    Calculates the time since the last recorded rain.
    rain_df: DataFrame with 'Time' (UTC datetime) and 'Precipitation_mm' columns.
    current_time_utc: Current time as an aware UTC datetime object.
    """
    try:
        if rain_df.empty:
            return None
        
        last_rain_events = rain_df[
            (rain_df['Precipitation_mm'] > 0.1) & (rain_df['Time'] < current_time_utc)
        ]
        if not last_rain_events.empty:
            last_rain_time_utc = last_rain_events['Time'].iloc[-1]
            if last_rain_time_utc.tzinfo is None:
                last_rain_time_utc = pytz.utc.localize(last_rain_time_utc)

            return current_time_utc - last_rain_time_utc
        return None
    except Exception as e:
        logger.error(f"Error in get_time_since_last_rain: {e}", exc_info=True)
        return None

def get_time_until_next_rain(rain_df: pd.DataFrame, current_time_utc: datetime) -> Optional[timedelta]:
    """
    Calculates the time until the next forecasted rain.
    rain_df: DataFrame with 'Time' (UTC datetime) and 'Precipitation_mm' columns.
    current_time_utc: Current time as an aware UTC datetime object.
    """
    try:
        if rain_df.empty:
            return None

        next_rain_events = rain_df[
            (rain_df['Precipitation_mm'] > 0.1) & (rain_df['Time'] >= current_time_utc)
        ]
        if not next_rain_events.empty:
            next_rain_time_utc = next_rain_events['Time'].iloc[0]
            if next_rain_time_utc.tzinfo is None:
                next_rain_time_utc = pytz.utc.localize(next_rain_time_utc)
            return next_rain_time_utc - current_time_utc
        return None
    except Exception as e:
        logger.error(f"Error in get_time_until_next_rain: {e}", exc_info=True)
        return None

## 2. DB HELPERS (MODIFIED FOR DJANGO ORM / MySQL)

def reactivate_due():
    """
    Reactivates alert rules whose reactivate_at time has passed.
    Uses Django ORM directly.
    """
    now_utc = timezone.now()
    updated_count = 0
    try:
        with transaction.atomic():
            # StaticThreshold
            count_st = StaticThreshold.objects.filter(
                active=False,
                reactivate_at__isnull=False,
                reactivate_at__lte=now_utc
            ).update(active=True, reactivate_at=None)
            updated_count += count_st
            logger.info(f"Reactivated {count_st} StaticThreshold rules.")

            # MovingThreshold
            count_mt = MovingThreshold.objects.filter(
                active=False,
                reactivate_at__isnull=False,
                reactivate_at__lte=now_utc
            ).update(active=True, reactivate_at=None)
            updated_count += count_mt
            logger.info(f"Reactivated {count_mt} MovingThreshold rules.")

            # AdvancedAlert
            count_aa = AdvancedAlert.objects.filter(
                active=False,
                reactivate_at__isnull=False,
                reactivate_at__lte=now_utc
            ).update(active=True, reactivate_at=None)
            updated_count += count_aa
            logger.info(f"Reactivated {count_aa} AdvancedAlert rules.")

        if updated_count > 0:
            logger.info(f"Total reactivated {updated_count} alert rules.")
    except Exception as e:
        logger.error(f"Error during reactivate_due: {e}", exc_info=True)


def load_rules(model_class: Any) -> List[Dict[str, Any]]:
    """
    Loads rules from a specified Django model.
    """
    try:
        rules_qs = model_class.objects.all().values()
        rules = list(rules_qs)
        logger.info(f"Loaded {len(rules)} rules from model '{model_class.__name__}'.")
        return rules
    except Exception as e:
        logger.error(f"Error loading rules from model {model_class.__name__}: {e}", exc_info=True)
        return []

# --- MODIFIED load_creek function to read directly from MySQL site-specific tables ---
def load_creek(site_code_from_rule: str) -> pd.DataFrame:
    """
    Loads creek data directly from the site-specific MySQL table.
    The table name is derived from the site_code.
    """
    try:
        if not isinstance(site_code_from_rule, str):
            logger.error(f"load_creek received non-string site identifier: {site_code_from_rule} (type: {type(site_code_from_rule)})")
            return pd.DataFrame()

        sanitized_site_code_lower = V.s(site_code_from_rule, "site_name").lower()
        
        # Ensure site_code is capitalized for MMW if necessary, for the TABLE NAME lookup
        # This mirrors the logic in get_creek_data.py where data is WRITTEN.
        site_code_for_table = site_code_from_rule
        if site_code_from_rule.lower() == 'scnf010':
            site_code_for_table = 'SCNF010'
        # Add similar logic for other Monitor My Watershed sites if their table names are capitalized
        # e.g., elif site_code_from_rule.lower() == 'north_fork_0':
        #           site_code_for_table = 'North_Fork_0'

        table_name = "".join(c if c.isalnum() or c == '_' else '_' for c in site_code_for_table.lower())
        
        logger.info(f"Attempting to load creek data for site: '{site_code_for_table}' from MySQL table: '{table_name}'.")

        MYSQL_HOST = os.getenv("MYSQL_HOST")
        MYSQL_USER = os.getenv("MYSQL_USER") # Corrected variable name from .env
        MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD") # Corrected variable name from .env
        MYSQL_DATABASE = os.getenv("MYSQL_DATABASE") # Corrected variable name from .env

        # CRITICAL FIX: The names of env vars must match your .env file
        # Previous: MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD, MYSQL_DATABASE
        # Your .env: MYSQL_HOST, MYSQL_DATABASE_USER, MYSQL_DATABASE_PASSWORD, MYSQL_DATABASE_NAME
        MYSQL_HOST = os.getenv("MYSQL_HOST")
        MYSQL_USER = os.getenv("MYSQL_DATABASE_USER") # Changed
        MYSQL_PASSWORD = os.getenv("MYSQL_DATABASE_PASSWORD") # Changed
        MYSQL_DATABASE = os.getenv("MYSQL_DATABASE_NAME") # Changed

        if not MYSQL_HOST or not MYSQL_USER or not MYSQL_PASSWORD or not MYSQL_DATABASE:
            logger.error("MySQL connection details missing from .env. Cannot load creek data. Check MYSQL_HOST, MYSQL_DATABASE_USER, MYSQL_DATABASE_PASSWORD, MYSQL_DATABASE_NAME.")
            return pd.DataFrame()

        conn_mysql = None
        try:
            conn_mysql = mysql.connector.connect(
                host=MYSQL_HOST,
                user=MYSQL_USER,
                password=MYSQL_PASSWORD,
                database=MYSQL_DATABASE,
                connection_timeout=30 # Use a timeout to prevent indefinite hangs
            )

            if not conn_mysql.is_connected():
                raise MySQLError("Failed to establish MySQL connection.")

            # Query the dynamically named table
            # Order by timestamp DESC and limit to get recent data, then reverse for oldest-first
            # We explicitly select only relevant columns.
            # NOTE: MySQL column names are often case-sensitive on some systems, but typically treated as lowercase unless quoted.
            # Using backticks for quoting to be safe.
            # Ensure 'timestamp' and all relevant COL values are selected
            
            # Dynamically get column names from the current table
            cursor = conn_mysql.cursor(buffered=True) # Use buffered cursor for SHOW COLUMNS
            cursor.execute(f"SHOW COLUMNS FROM `{table_name}`")
            db_columns = [col[0] for col in cursor.fetchall()]

            # Filter for columns that are in our COL map, plus 'timestamp' and 'site_code', 'uuid'
            relevant_columns = ['timestamp', 'site_code', 'uuid'] + \
                                [col_name for col_name in db_columns if col_name in COL.values()]
            
            # Filter out duplicates and ensure valid SQL column names
            select_cols_sql = ", ".join([f"`{col}`" for col in sorted(list(set(relevant_columns))) if re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', col)])

            if not select_cols_sql:
                logger.warning(f"No relevant columns found in MySQL table '{table_name}' for data loading. Skipping.")
                return pd.DataFrame()

            query = f"SELECT {select_cols_sql} FROM `{table_name}` ORDER BY timestamp DESC LIMIT 20000"
            
            logger.debug(f"Executing MySQL query for site '{site_code_for_table}': {query}")

            df = pd.read_sql(query, conn_mysql)
            
            if df.empty:
                logger.warning(f"No data found for site '{site_code_for_table}' in MySQL table '{table_name}'. Returning empty DataFrame.")
                return pd.DataFrame()

            # Ensure timestamp is timezone-aware UTC and set as index
            if 'timestamp' in df.columns:
                df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
                df.dropna(subset=['timestamp'], inplace=True)
                # MySQL DATETIME columns typically store naive datetimes. Localize to UTC.
                df['timestamp'] = df['timestamp'].dt.tz_localize(pytz.utc)
                df = df.set_index('timestamp').sort_index()
            else:
                logger.error(f"Timestamp column missing from fetched MySQL data for site '{site_code_for_table}'. Cannot process.")
                return pd.DataFrame()
            
            # Ensure all numeric columns are actually numeric, coercing errors
            for col in df.columns:
                if col != 'timestamp': # Already handled the index
                    df[col] = pd.to_numeric(df[col], errors='coerce')

            logger.info(f"Successfully loaded {len(df)} rows for site '{site_code_for_table}' from MySQL table '{table_name}'. DataFrame columns: {df.columns.tolist()}")
            
            return df

        except MySQLError as db_e:
            logger.error(f"MySQL DB connection/query error for site '{site_code_for_table}' table '{table_name}': {db_e}", exc_info=True)
            return pd.DataFrame()
        except Exception as e:
            logger.error(f"Unhandled error during MySQL data load for site '{site_code_for_table}' table '{table_name}': {e}", exc_info=True)
            return pd.DataFrame()
        finally:
            if conn_mysql and conn_mysql.is_connected():
                conn_mysql.close()

    except Exception as e_outer:
        logger.error(f"Failed to load creek data for site '{site_code_from_rule}': {e_outer}", exc_info=True)
        # Log AlertEvent for data loading failure
        AlertEvent.log_event(
            site_code=site_code_from_rule, sensor_type='N/A', alert_type="data_load_error",
            trigger_value=0.0, rain_pause_applied=False, email_status="N/A", sms_status="N/A",
            notes=f"Data load failure for site {site_code_from_rule}: {e_outer}"
        )
        return pd.DataFrame()


def create_features(
    df: pd.DataFrame,
    weather_df: pd.DataFrame,
    target_sensor_mapped: str, # This is the COL value (EXACT DB COLUMN NAME)
    sensor_features_mapped: List[str], # These are COL values (EXACT DB COLUMN NAMES)
    weather_features_raw: List[str] # These are names like 'temp_c', 'rain_mm' from WeatherAPI
) -> Tuple[pd.DataFrame, pd.Series, List[str]]:
    """
    Creates comprehensive time-series and weather-related features for ML models.
    All features are based on current or past information only.
    """
    df_processed = df.copy()

    # Ensure df_processed index has a name 'timestamp'
    if df_processed.index.name == None: # Corrected from === to ==
        df_processed.index.name = 'timestamp'
    elif df_processed.index.name != 'timestamp':
        df_processed.index.name = 'timestamp'

    # Convert all relevant sensor data columns (which are expected to be present as exact DB column names) to numeric.
    all_sensor_data_cols = [col for col in ([target_sensor_mapped] + sensor_features_mapped) if col in df_processed.columns]
    
    for col in all_sensor_data_cols:
        df_processed[col] = pd.to_numeric(df_processed[col], errors='coerce')

    # --- Merge with weather features ---
    if not weather_df.empty and weather_features_raw:
        if 'Time' in weather_df.columns:
            weather_df_indexed = weather_df.set_index('Time')
        else:
            weather_df_indexed = weather_df.copy()

        # Ensure weather data is UTC-aware
        if weather_df_indexed.index.tz is None:
            weather_df_indexed = weather_df_indexed.tz_localize('UTC')
        elif weather_df_indexed.index.tz != pytz.utc:
            weather_df_indexed = weather_df_indexed.tz_convert('UTC')

        # Ensure weather_df_indexed index has a name 'timestamp' for merging
        if weather_df_indexed.index.name is None:
            weather_df_indexed.index.name = 'timestamp'
        elif weather_df_indexed.index.name != 'timestamp':
            weather_df_indexed.index.name = 'timestamp'

        # Select valid weather columns from the weather DataFrame for merging
        valid_weather_cols_to_merge = [col for col in weather_features_raw if col in weather_df_indexed.columns]
        weather_df_for_merge = weather_df_indexed[valid_weather_cols_to_merge].apply(pd.to_numeric, errors='coerce')
        
        # Ensure common column names (like 'timestamp') are handled correctly before merge_asof
        # Reset index to allow merging on 'timestamp' column
        df_processed_reset = df_processed.reset_index()
        weather_df_for_merge_reset = weather_df_for_merge.reset_index()


        df_merged = pd.merge_asof(
            df_processed_reset,
            weather_df_for_merge_reset,
            on='timestamp',
            direction='nearest', # Find the nearest weather observation
            tolerance=pd.Timedelta('30min') # Max time difference for a match
        )
        
        df_processed = df_merged.set_index('timestamp')
        df_processed.index.name = 'timestamp'

        # Rename merged weather columns if they acquired a '_y' suffix due to merge conflict
        rename_map = {}
        for wf in weather_features_raw:
            if f"{wf}_y" in df_processed.columns:
                rename_map[f"{wf}_y"] = wf
            elif wf not in df_processed.columns and f"{wf}_x" in df_processed.columns:
                # If original column was present (as _x) and weather data added it (as _y), ensure it's named correctly
                rename_map[f"{wf}_x"] = wf 

        if rename_map:
            df_processed.rename(columns=rename_map, inplace=True)
            logger.debug(f"create_features: Renamed merged weather columns: {rename_map}")

        logger.debug(f"Weather feature integration attempted for features: {valid_weather_cols_to_merge}. df_processed columns now: {df_processed.columns.tolist()}")
    else:
        logger.info("No relevant weather columns found in df_processed for weather-specific features.")
        features_data['temp_x_rain'] = np.nan
        features_data['depth_x_rain'] = np.nan


    # Calculate frequency for rolling window calculations
    freq_series = df_processed.index.to_series().diff().dropna()
    freq_minutes = freq_series.median().total_seconds() / 60 if not freq_series.empty else 5
    if freq_minutes == 0: # Avoid division by zero if all timestamps are identical
        freq_minutes = 5

    features_data = {}
    
    # Check if the target sensor column is in the DataFrame (now exact DB COLUMN NAME)
    if target_sensor_mapped not in df_processed.columns:
        logger.error(f"Target sensor '{target_sensor_mapped}' (mapped) not found in processed DataFrame. Cannot create features.")
        return pd.DataFrame(), pd.Series(), []
    
    # Ensure all specified sensor features exist in the DataFrame, adding as NaN if missing (now exact DB COLUMN NAMES)
    for sf_mapped in sensor_features_mapped:
        if sf_mapped not in df_processed.columns:
            df_processed[sf_mapped] = np.nan # Add as NaN to keep consistent columns for ML if data is missing
            logger.info(f"create_features: Mapped sensor feature '{sf_mapped}' not found in df_processed columns. Added as NaN.")


    # --- Time-Based Features ---
    features_data['hour_of_day'] = df_processed.index.hour
    features_data['day_of_week'] = df_processed.index.dayofweek
    features_data['day_of_year'] = df_processed.index.dayofyear
    features_data['month'] = df_processed.index.month
    features_data['is_weekend'] = (df_processed.index.dayofweek >= 5).astype(int)

    # Cyclical features for time
    features_data['hour_sin'] = np.sin(2 * np.pi * df_processed.index.hour / 24)
    features_data['hour_cos'] = np.cos(2 * np.pi * df_processed.index.hour / 24)
    features_data['dayofweek_sin'] = np.sin(2 * np.pi * df_processed.index.dayofweek / 7)
    features_data['dayofweek_cos'] = np.cos(2 * np.pi * df_processed.index.dayofweek / 7)


    # --- Lagged Sensor Features ---
    lag_hours_list = [1, 2, 3, 6, 12, 24]
    
    for lag_h in lag_hours_list:
        periods = int(lag_h * 60 / freq_minutes)
        if periods <= 0: periods = 1
        features_data[f'{target_sensor_mapped}_lag_{lag_h}h'] = df_processed[target_sensor_mapped].shift(periods=periods)
        
    for s_feat_mapped in sensor_features_mapped:
        for lag_h in lag_hours_list:
            periods = int(lag_h * 60 / freq_minutes)
            if periods <= 0: periods = 1
            features_data[f'{s_feat_mapped}_lag_{lag_h}h'] = df_processed[s_feat_mapped].shift(periods=periods)


    # --- Rolling Statistics ---
    window_hours_list = [1, 3, 6, 12, 24]
    for window_h in window_hours_list:
        window_periods = int(window_h * 60 / freq_minutes)
        if window_periods <= 0: window_periods = 1
        
        for stat_type in ['mean', 'std', 'min', 'max', 'median']:
            features_data[f'{target_sensor_mapped}_rolling_{stat_type}_{window_h}h'] = \
                getattr(df_processed[target_sensor_mapped].rolling(window=window_periods, min_periods=1), stat_type)()
        
        for s_feat_mapped in sensor_features_mapped:
            for stat_type in ['mean', 'std', 'min', 'max', 'median']:
                features_data[f'{s_feat_mapped}_rolling_{stat_type}_{window_h}h'] = \
                    getattr(df_processed[s_feat_mapped].rolling(window=window_periods, min_periods=1), stat_type)()


    # --- Derivative Features ---
    features_data[f'{target_sensor_mapped}_diff_1'] = df_processed[target_sensor_mapped].diff(periods=1)
    features_data[f'{target_sensor_mapped}_diff_6h'] = df_processed[target_sensor_mapped].diff(periods=int(6*60/freq_minutes))
    features_data[f'{target_sensor_mapped}_diff_24h'] = df_processed[target_sensor_mapped].diff(periods=int(24*60/freq_minutes))
    
    for s_feat_mapped in sensor_features_mapped:
        features_data[f'{s_feat_mapped}_diff_1'] = df_processed[s_feat_mapped].diff(periods=1)


    # --- Weather-Specific Features ---
    # Ensure these are actual column names from the merged df_processed
    final_weather_cols_for_features = [col for col in weather_features_raw if col in df_processed.columns]

    if final_weather_cols_for_features:
        for w_feat in final_weather_cols_for_features:
            for lag_h in [1, 6, 12, 24]:
                periods = int(lag_h * 60 / freq_minutes)
                if periods <= 0: periods = 1
                features_data[f'{w_feat}_lag_{lag_h}h'] = df_processed[w_feat].shift(periods=periods)
            
            if w_feat == 'rain_mm':
                for roll_h in [1, 3, 6, 12, 24]:
                    window_periods = int(roll_h * 60 / freq_minutes)
                    if window_periods <= 0: window_periods = 1
                    features_data[f'{w_feat}_roll_{roll_h}h_sum'] = df_processed[w_feat].rolling(window=window_periods, min_periods=1).sum()

            features_data[f'{w_feat}_diff_1'] = df_processed[w_feat].diff(periods=1)

        if 'rain_mm' in df_processed.columns:
            rain_gt_zero = (df_processed['rain_mm'] > 0).astype(int)
            features_data['is_raining'] = rain_gt_zero
            features_data['recent_heavy_rain'] = (features_data.get(f'rain_mm_roll_1h_sum', pd.Series(index=df_processed.index)) > 3).astype(int)
            features_data['rain_event'] = rain_gt_zero
            features_data['rain_event_change'] = rain_gt_zero.diff().fillna(0)
            
            rain_mm_fillna_zero = df_processed['rain_mm'].fillna(0)
            if not rain_mm_fillna_zero.empty:
                features_data['rain_exp_decay'] = rain_mm_fillna_zero.iloc[::-1].ewm(alpha=0.01).mean().iloc[::-1]
            else:
                features_data['rain_exp_decay'] = np.nan

        # Interaction terms using actual sensor column names (from COL) and weather data
        depth_col_name = COL.get('depth') # Get the actual DB column name for 'depth' from the COL mapping
        if 'temp_c' in df_processed.columns and 'rain_mm' in df_processed.columns:
            if (df_processed['rain_mm'] > 0).any():
                features_data['temp_x_rain'] = df_processed['temp_c'] * df_processed['rain_mm']
            else:
                features_data['temp_x_rain'] = np.nan
        else:
            features_data['temp_x_rain'] = np.nan
            
        if depth_col_name and depth_col_name in df_processed.columns and 'rain_mm' in df_processed.columns:
            if (df_processed['rain_mm'] > 0).any():
                features_data['depth_x_rain'] = df_processed[depth_col_name] * df_processed['rain_mm']
            else:
                features_data['depth_x_rain'] = np.nan
        else:
            features_data['depth_x_rain'] = np.nan

    else:
        logger.info("No relevant weather columns found in df_processed for weather-specific features.")
        features_data['temp_x_rain'] = np.nan
        features_data['depth_x_rain'] = np.nan


    # --- Custom Anomaly-Related Flags ---
    if target_sensor_mapped in df_processed.columns:
        features_data[f'{target_sensor_mapped}_is_spike'] = (df_processed[target_sensor_mapped].diff().abs() > 50).astype(int)
    
    rain_6h_sum_series = features_data.get('rain_mm_roll_6h_sum', pd.Series(index=df_processed.index, dtype=float))
    if not rain_6h_sum_series.empty and 'rain_mm' in df_processed.columns:
        features_data['dry_then_rain'] = (
            (rain_6h_sum_series < 0.5) & (df_processed['rain_mm'] > 0.2)
        ).astype(int)
    else:
        features_data['dry_then_rain'] = np.nan
        
    depth_col_name = COL.get('depth')
    depth_diff_1_series = features_data.get(f'{depth_col_name}_diff_1', pd.Series(index=df_processed.index, dtype=float))
    if depth_col_name and not depth_diff_1_series.empty and 'rain_mm' in df_processed.columns:
        features_data['flash_flood_risk'] = (
            (depth_diff_1_series > 1.0) & (df_processed['rain_mm'] > 0.5)
        ).astype(int)
    else:
        features_data['flash_flood_risk'] = np.nan
        
    cond_col_name = COL.get('conductivity')
    cond_diff_1_series = features_data.get(f'{cond_col_name}_diff_1', pd.Series(index=df_processed.index, dtype=float))
    if cond_col_name and not cond_diff_1_series.empty and 'rain_mm' in df_processed.columns:
        features_data['first_flush'] = (
            (cond_diff_1_series > 10) & (df_processed['rain_mm'] < 0.5)
        ).astype(int)
    else:
        features_data['first_flush'] = np.nan


    # --- Finalize X and y ---
    X_full = pd.DataFrame(features_data, index=df_processed.index)

    y_full = df_processed[target_sensor_mapped].copy()

    if f'{target_sensor_mapped}_lag_1h' in X_full.columns:
        initial_nan_subset = [target_sensor_mapped, f'{target_sensor_mapped}_lag_1h']
    else:
        initial_nan_subset = [target_sensor_mapped]

    combined_df = pd.concat([X_full, y_full.rename(target_sensor_mapped)], axis=1)
    combined_df.dropna(subset=initial_nan_subset, inplace=True)

    X = combined_df.drop(columns=[target_sensor_mapped], errors='ignore').copy()
    y = combined_df[target_sensor_mapped].copy()

    if X.empty or y.empty or len(X) != len(y):
        logger.warning(f"Empty dataset after feature creation. X: {len(X)}, y: {len(y)}. Original data had {len(df)} rows.")
        return pd.DataFrame(), pd.Series(), []
    
    final_feature_order = sorted(X.columns.tolist())
    X = X[final_feature_order]

    return X, y, final_feature_order

# Helper function to create model with imputer and scaler within a pipeline
def make_model_pipeline_with_imputation(model_instance):
    return make_pipeline(SimpleImputer(strategy='mean'), StandardScaler(), model_instance)

def train_model(rule: dict, site_code_val: str, df_creek_historical: pd.DataFrame, weather_df_historical: pd.DataFrame) -> Optional[Tuple[Any, StandardScaler, SimpleImputer, List[str]]]:
    """
    Trains an ML model for a given AdvancedAlert rule, now including Optuna sweep for
    hyperparameter and feature selection on every retrain, for the specified model type,
    or across all models if 'best' is chosen.
    """
    rule_id = rule['id']
    site_code = site_code_val
    predict_target_raw = rule['predict_target']
    model_type_str = rule['model_type']
    training_days = rule['training_days']
    sensor_features_raw = rule.get('sensor_features', [])
    weather_features_raw = rule.get('weather_features', [])

    logger.info(f"Training model for Advanced Rule ID {rule_id} (Site: {site_code}, Target: {predict_target_raw}, Model: {model_type_str}) - STARTING OPTUNA SWEEP")

    # Sanitization and mapping of input sensor names from rule to actual DB column names.
    sanitized_predict_target = _sanitize_feature_name_input(predict_target_raw)
    final_predict_target_mapped = COL.get(sanitized_predict_target, sanitized_predict_target)

    if not final_predict_target_mapped or final_predict_target_mapped == '_':
        logger.critical(f"Rule {rule_id}: Predicted target '{predict_target_raw}' became empty or invalid '{final_predict_target_mapped}'. Cannot train.")
        return None

    final_sensor_features_mapped = []
    if isinstance(sensor_features_raw, str):
        try:
            sensor_features_raw = ast.literal_eval(sensor_features_raw)
        except (ValueError, SyntaxError) as e:
            logger.error(f"Rule {rule_id}: Failed to parse sensor_features: {sensor_features_raw} - {e}. Using empty list.", exc_info=True)
            sensor_features_raw = []

    for sf_raw in sensor_features_raw:
        sf_sanitized = _sanitize_feature_name_input(sf_raw)
        mapped_sf = COL.get(sf_sanitized, sf_sanitized) # Map to actual DB column name
        if mapped_sf and mapped_sf != '_':
            final_sensor_features_mapped.append(mapped_sf)
        else:
            logger.warning(f"Rule {rule_id}: Sensor feature '{sf_raw}' became invalid '{mapped_sf}' after sanitization/mapping. Skipping for training.")

    if isinstance(weather_features_raw, str):
        try:
            weather_features_raw = ast.literal_eval(weather_features_raw)
        except (ValueError, SyntaxError) as e:
            logger.error(f"Rule {rule_id}: Failed to parse weather_features: {weather_features_raw} - {e}. Using empty list for training.", exc_info=True)
            weather_features_raw = []

    end_date = datetime.now(pytz.utc)
    start_date = end_date - timedelta(days=training_days)
    
    df_train_raw = df_creek_historical[(df_creek_historical.index >= start_date) & (df_creek_historical.index <= end_date)].copy()
    
    if df_train_raw.empty or len(df_train_raw) < 50:
        logger.warning(f"Not enough historical data ({len(df_train_raw)} rows) for training rule {rule_id}. Skipping training.")
        return None

    # --- Feature Creation (for the entire training dataset) ---
    X_full, y_full, all_potential_features = create_features(
        df_train_raw, 
        weather_df_historical, 
        final_predict_target_mapped,
        final_sensor_features_mapped,
        weather_features_raw
    )

    if X_full.empty or y_full.empty or len(X_full) != len(y_full):
        logger.warning(f"Feature creation resulted in empty or mismatched dataset for rule {rule_id}. X_len={len(X_full)}, y_len={len(y_full)}. Skipping training.")
        return None
    
    # Split into training and validation sets for Optuna's objective (shuffle=False for time series)
    X_train_opt, X_val_opt, y_train_opt, y_val_opt = train_test_split(
        X_full, y_full, test_size=0.2, random_state=42, shuffle=False 
    )
    
    # --- OPTUNA OBJECTIVE FUNCTION ---
    def objective_for_sweep(trial):
        # Feature selection for THIS trial based on Optuna's suggestions
        selected_features_for_this_trial_raw = [f for f in all_potential_features if trial.suggest_categorical(f"include_feature_{f}", [True, False])]
        
        # CRUCIAL ADDITION: Filter out features that are ALL NaN or have ZERO variance in the current data
        valid_selected_features = []
        for feature in selected_features_for_this_trial_raw:
            if feature in X_train_opt.columns:
                if X_train_opt[feature].isnull().all() or (X_train_opt[feature].nunique() <= 1):
                    logger.debug(f"Optuna Trial {trial.number}: Skipping selected feature '{feature}' as it is all NaN or constant.")
                else:
                    valid_selected_features.append(feature)
            else:
                logger.debug(f"Optuna Trial {trial.number}: Selected feature '{feature}' not found in X_train_opt columns. Skipping.")

        if not valid_selected_features:
            logger.warning(f"Optuna Trial {trial.number}: No valid features selected or remaining after filtering. Returning inf.")
            return float('inf')
            
        X_train_current_trial = X_train_opt[valid_selected_features]
        X_val_current_trial = X_val_opt[valid_selected_features]

        # --- Model Selection and Hyperparameter Tuning within the objective ---
        if model_type_str == 'best':
            classifier_name = trial.suggest_categorical("classifier", list(MODEL_CLASSES.keys()))
            base_model_class_for_trial = MODEL_CLASSES[classifier_name]
            logger.debug(f"Optuna Trial {trial.number}: Suggested model type: {classifier_name}")
        else:
            classifier_name = model_type_str
            base_model_class_for_trial = MODEL_CLASSES.get(model_type_str)
            if base_model_class_for_trial is None:
                logger.warning(f"Model type '{model_type_str}' not found in MODEL_CLASSES for fixed selection. Returning inf for this trial.")
                return float('inf')

        params = {}
        if base_model_class_for_trial in [RandomForestRegressor, GradientBoostingRegressor, HistGradientBoostingRegressor, MLPRegressor]:
            params["random_state"] = 42
            
        if base_model_class_for_trial == RandomForestRegressor:
            params.update({
                "n_estimators": trial.suggest_int("n_estimators", 50, 250),
                "max_depth": trial.suggest_int("max_depth", 5, 20),
                "max_features": trial.suggest_float("max_features", 0.4, 1.0),
                "min_samples_split": trial.suggest_int("min_samples_split", 2, 10),
                "n_jobs": -1
            })
        elif base_model_class_for_trial == GradientBoostingRegressor:
            params.update({
                "n_estimators": trial.suggest_int("gb_n_estimators", 50, 250),
                "learning_rate": trial.suggest_float("gb_learning_rate", 0.01, 0.2, log=True),
                "max_depth": trial.suggest_int("gb_max_depth", 3, 10),
                "subsample": trial.suggest_float("gb_subsample", 0.6, 1.0)
            })
        elif base_model_class_for_trial == Ridge:
            params.update({
                "alpha": trial.suggest_float("ridge_alpha", 0.1, 10.0, log=True)
            })
        elif base_model_class_for_trial == KNeighborsRegressor:
            params.update({
                "n_neighbors": trial.suggest_int("knn_n_neighbors", 3, 15),
                "weights": trial.suggest_categorical("knn_weights", ['uniform', 'distance']),
                "p": trial.suggest_int("knn_p", 1, 2)
            })
        elif base_model_class_for_trial == SVR:
            params.update({
                "C": trial.suggest_float("svr_C", 0.1, 10.0, log=True),
                "epsilon": trial.suggest_float("svr_epsilon", 0.01, 0.5),
                "kernel": trial.suggest_categorical("svr_kernel", ['linear', 'rbf'])
            })
        elif base_model_class_for_trial == MLPRegressor:
            params.update({
                "hidden_layer_sizes": trial.suggest_categorical("mlp_hidden_layers", [(50,), (100,), (50, 50), (100, 50)]),
                "activation": trial.suggest_categorical("mlp_activation", ['relu', 'tanh']),
                "alpha": trial.suggest_float("mlp_alpha", 0.0001, 0.1, log=True),
                "max_iter": 500
            })
        elif base_model_class_for_trial == HistGradientBoostingRegressor:
            params.update({
                "max_iter": trial.suggest_int("hgb_max_iter", 50, 500),
                "learning_rate": trial.suggest_float("hgb_learning_rate", 0.01, 0.2, log=True),
                "max_depth": trial.suggest_int("hgb_max_depth", 3, 10)
            })
        else:
            logger.warning(f"No specific Optuna search space defined for model type {base_model_class_for_trial.__name__}. Returning inf for this trial.")
            return float('inf')

        try:
            model_pipeline = make_pipeline(
                SimpleImputer(strategy='mean'),
                StandardScaler(),
                base_model_class_for_trial(**params)
            )
            
            model_pipeline.fit(X_train_current_trial, y_train_opt)
            y_pred_val = model_pipeline.predict(X_val_current_trial)
            
            if np.any(np.isnan(y_pred_val)) or np.any(np.isinf(y_pred_val)):
                logger.warning(f"Optuna Trial {trial.number} ({classifier_name}): Predictions contain NaN or Inf values. Returning inf.")
                return float('inf')

            return root_mean_squared_error(y_val_opt, y_pred_val)
            
        except Exception as e:
            logger.warning(f"Optuna Trial {trial.number} ({classifier_name}) encountered an error during model fitting/prediction: {e}. Returning inf.", exc_info=False)
            return float('inf')

    # --- Run Optuna Study ---
    n_trials_for_sweep = 50 
    logger.info(f"Advanced Rule {rule_id}: Running Optuna sweep with {n_trials_for_sweep} trials for Model(s): {model_type_str if model_type_str != 'best' else 'ALL'}.")
    
    optuna.logging.set_verbosity(optuna.logging.WARNING) 
    
    study = optuna.create_study(direction="minimize")
    try:
        study.optimize(objective_for_sweep, n_trials=n_trials_for_sweep, show_progress_bar=False)
    except Exception as e:
        logger.error(f"Optuna optimization failed for rule {rule_id}: {e}", exc_info=True)
        return None

    # Handle case where all trials failed
    if not study.trials or all(t.state != optuna.trial.TrialState.COMPLETE for t in study.trials):
        logger.error(f"Optuna sweep for rule {rule_id}: All trials failed or none completed. Cannot find best trial. Skipping training.")
        return None

    best_trial = study.best_trial
    best_params_from_sweep = best_trial.params
    best_rmse = best_trial.value
    logger.info(f"Advanced Rule {rule_id}: Optuna Best Trial RMSE: {best_rmse:.2f}, Best Params: {best_params_from_sweep}")

    # Extract final model name (from Optuna's 'classifier' suggestion if 'best' was chosen)
    if model_type_str == 'best':
        final_classifier_name = best_params_from_sweep.get('classifier', 'RandomForest')
        final_base_model_class = MODEL_CLASSES.get(final_classifier_name, RandomForestRegressor)
    else:
        final_classifier_name = model_type_str
        final_base_model_class = MODEL_CLASSES.get(model_type_str)
        if final_base_model_class is None:
            logger.error(f"Rule {rule_id}: Final model type '{model_type_str}' not found in MODEL_CLASSES. Cannot train.")
            return None

    # Extract actual model parameters and selected feature names from best_params_from_sweep
    final_model_hyperparameters = {}
    for k, v in best_params_from_sweep.items():
        if not k.startswith("include_feature_") and k != "classifier":
            # Strip model-specific prefixes for final model initialization
            if k.startswith("ridge_"):
                final_model_hyperparameters['alpha'] = v
            elif k.startswith("gb_"):
                final_model_hyperparameters[k.replace("gb_", "")] = v
            elif k.startswith("knn_"):
                final_model_hyperparameters[k.replace("knn_", "")] = v
            elif k.startswith("svr_"):
                final_model_hyperparameters[k.replace("svr_", "")] = v
            elif k.startswith("mlp_"):
                final_model_hyperparameters[k.replace("mlp_", "")] = v
            elif k.startswith("hgb_"):
                final_model_hyperparameters[k.replace("hgb_", "")] = v
            else:
                final_model_hyperparameters[k] = v

    selected_features_for_final_model = [f.replace("include_feature_", "") for f in best_params_from_sweep if f.startswith("include_feature_") and best_params_from_sweep[f]]

    if not selected_features_for_final_model:
        logger.warning(f"Optuna sweep for rule {rule_id} resulted in no selected features. Using all potential features as fallback for final model.")
        selected_features_for_final_model = all_potential_features

    # Retrain the FINAL model on the full X_full data using best params and features
    if 'random_state' in final_model_hyperparameters and final_base_model_class in [RandomForestRegressor, GradientBoostingRegressor, MLPRegressor, HistGradientBoostingRegressor]:
        if 'random_state' not in final_model_hyperparameters:
            final_model_hyperparameters['random_state'] = 42
    elif 'random_state' in final_model_hyperparameters and final_base_model_class not in [RandomForestRegressor, GradientBoostingRegressor, MLPRegressor, HistGradientBoostingRegressor]:
        logger.warning(f"Removing 'random_state' from hyperparameters for {final_base_model_class.__name__} as it doesn't accept it.")
        final_model_hyperparameters.pop('random_state', None)

    final_model_instance = final_base_model_class(**final_model_hyperparameters)

    # Recreate the final pipeline using the best features found by Optuna
    final_pipeline = make_pipeline(
        SimpleImputer(strategy='mean'),
        StandardScaler(),
        final_model_instance
    )

    X_final_train = X_full[selected_features_for_final_model]
    y_final_train = y_full

    final_pipeline.fit(X_final_train, y_final_train)
    logger.info(f"Advanced Rule {rule_id}: Final model ({final_classifier_name}) trained with best parameters and features from Optuna.")

    final_imputer_component = final_pipeline.named_steps['simpleimputer']
    final_scaler_component = final_pipeline.named_steps['standardscaler']
    
    final_estimator = None
    for name, step in final_pipeline.steps:
        if isinstance(step, tuple(MODEL_CLASSES.values())):
            final_estimator = step
            break
    
    if final_estimator is None:
        logger.error(f"Could not find the final estimator in the pipeline for rule {rule_id}. This should not happen.")
        return None, None, None, None


    return final_estimator, final_scaler_component, final_imputer_component, selected_features_for_final_model

# --- Modified predict_and_check_advanced_alert ---
def predict_and_check_advanced_alert(
    rule: dict,
    df_creek_current_and_historical: pd.DataFrame,
    weather_df_current_and_historical: pd.DataFrame,
    model_obj: Any,
    scaler: StandardScaler,
    imputer: SimpleImputer,
    trained_feature_names: List[str]
) -> Tuple[bool, str, float]:
    """
    Makes a prediction using the trained model and checks if an advanced alert condition is met.
    This function processes the input features sequentially using the provided imputer, scaler, and model_obj.
    """
    rule_id = rule['id']
    site_code = rule['site_name_id']
    predict_target_raw = rule['predict_target']
    threshold_upper = rule.get('threshold_upper')
    threshold_lower = rule.get('threshold_lower')
    sensor_features_raw = rule.get('sensor_features', [])
    weather_features_raw = rule.get('weather_features', [])

    sanitized_predict_target = _sanitize_feature_name_input(predict_target_raw)
    # Get the actual database column name from COL based on the sensor type
    final_predict_target_mapped = COL.get(sanitized_predict_target, sanitized_predict_target)

    if not final_predict_target_mapped or final_predict_target_mapped == '_':
        logger.error(f"Rule {rule_id}: Predicted target '{predict_target_raw}' became empty or invalid '{final_predict_target_mapped}'. Cannot predict.")
        return False, f"Invalid target sensor: '{predict_target_raw}'", np.nan

    final_sensor_features_mapped = []
    if isinstance(sensor_features_raw, str):
        try:
            sensor_features_raw = ast.literal_eval(sensor_features_raw)
        except (ValueError, SyntaxError) as e:
            logger.error(f"Rule {rule_id}: Failed to parse sensor_features: {sensor_features_raw} - {e}. Using empty list for prediction.", exc_info=True)
            sensor_features_raw = []

    for sf_raw in sensor_features_raw:
        sf_sanitized = _sanitize_feature_name_input(sf_raw)
        mapped_sf = COL.get(sf_sanitized, sf_sanitized) # Map to actual DB column name
        if mapped_sf and mapped_sf != '_':
            final_sensor_features_mapped.append(mapped_sf)
        else:
            logger.warning(f"Rule {rule_id}: Sensor feature '{sf_raw}' became invalid '{mapped_sf}' after sanitization/mapping. Skipping for prediction.")

    if isinstance(weather_features_raw, str):
        try:
            weather_features_raw = ast.literal_eval(weather_features_raw)
        except (ValueError, SyntaxError) as e:
            logger.error(f"Rule {rule_id}: Failed to parse weather_features: {weather_features_raw} - {e}. Using empty list for prediction.", exc_info=True)
            weather_features_raw = []

    df_creek_prepared_for_features = df_creek_current_and_historical.copy()
    # Ensure all columns that should be numeric are converted
    for col in df_creek_prepared_for_features.columns:
        if pd.api.types.is_object_dtype(df_creek_prepared_for_features[col]):
            df_creek_prepared_for_features[col] = pd.to_numeric(df_creek_prepared_for_features[col], errors='coerce')


    if final_predict_target_mapped not in df_creek_prepared_for_features.columns:
        logger.error(f"Target sensor '{final_predict_target_mapped}' (mapped) not found in processed DataFrame. Cannot predict.")
        return False, f"Mapped target sensor '{final_predict_target_mapped}' data missing for prediction", np.nan
        
    current_value = pd.to_numeric(df_creek_prepared_for_features[final_predict_target_mapped].iloc[-1], errors='coerce')
    if pd.isna(current_value):
        logger.warning(f"Current value for target sensor '{final_predict_target_mapped}' is NaN for rule {rule_id}. Cannot predict.")
        return False, "Current target value is NaN", np.nan

    # Create features for the latest data point
    X_predict_full, y_dummy, _ = create_features(
        df_creek_prepared_for_features,
        weather_df_current_and_historical,
        final_predict_target_mapped,
        final_sensor_features_mapped,
        weather_features_raw
    )

    if X_predict_full.empty:
        logger.warning(f"Feature creation failed for prediction for rule {rule_id}. No features generated.")
        return False, "Feature creation failed for prediction", np.nan

    X_predict_single = X_predict_full.tail(1)
    
    if X_predict_single.empty:
        logger.warning(f"Failed to extract single prediction row for rule {rule_id}. X_predict_full was empty after tail(1).")
        return False, "Failed to extract single prediction row from features", np.nan
        
    # Crucial: Reindex the single prediction row to the exact columns and order
    # that the model was trained on. Fill any missing columns with NaN.
    X_predict_single_aligned = X_predict_single.reindex(columns=trained_feature_names, fill_value=np.nan)
    
    try:
        # Apply imputer first
        X_predict_imputed_array = imputer.transform(X_predict_single_aligned)
        
        # Apply scaler next
        X_predict_scaled_array = scaler.transform(X_predict_imputed_array)
        
        # Predict with the final model object
        predicted_value = model_obj.predict(X_predict_scaled_array)[0]
        
        logger.debug(f"Advanced Rule {rule_id}: Current value: {current_value:.2f}, Predicted value: {predicted_value:.2f}")

        alert_condition_met = False
        log_msg_prefix = ""

        upper_percentage = float(threshold_upper) if threshold_upper is not None else 0.0
        lower_percentage = float(threshold_lower) if threshold_lower is not None else 0.0 # This was the specific typo in the user provided trace.

        upper_bound_val = predicted_value * (1 + upper_percentage / 100.0)
        lower_bound_val = predicted_value * (1 + lower_percentage / 100.0)

        if not (lower_bound_val <= current_value <= upper_bound_val):
            alert_condition_met = True
            log_msg_prefix = (
                f"ADVANCED ALERT THRESHOLD MET! Rule ID: {rule_id}, Site: {site_code}, "
                f"Sensor: {predict_target_raw}, Value: {current_value:.2f}, Predicted: {predicted_value:.2f}, "
                f"Bounds: ({lower_bound_val:.2f}, {upper_bound_val:.2f})"
            )
        else:
            log_msg_prefix = (
                f"Advanced Rule {rule_id}: Conditions not met. Current {current_value:.2f}, "
                f"Predicted {predicted_value:.2f}, Lo Thresh {lower_bound_val:.2f}, Hi Thresh {upper_bound_val:.2f}"
            )
            logger.debug(log_msg_prefix)

        return alert_condition_met, log_msg_prefix, predicted_value

    except Exception as e:
        logger.error(f"Error during prediction or alert check for rule {rule_id}: {e}", exc_info=True)
        return False, f"Prediction error: {e}", np.nan

## 3. ALERT DELIVERY

EMAIL_USER = os.getenv("EMAIL_HOST_USER")
EMAIL_PASS = os.getenv("EMAIL_HOST_PASSWORD")
FROM_EMAIL = os.getenv("FROM_EMAIL", "strawberrycreekintern@gmail.com")
TWILIO_SID, TWILIO_TOK = os.getenv("TWILIO_SID", ""), os.getenv("TWILIO_TOKEN", "")
FROM_SMS = os.getenv("FROM_SMS", "+18555963951")

def _send_email(arr: pd.Series, rcpts: List[str], site: str, sensor: str):
    if not rcpts:
        logger.info(f"No email recipients for alert: Site {site}, Sensor {sensor}. Skipping email.")
        return "skipped_no_recipients"
    if not EMAIL_USER or not EMAIL_PASS or not FROM_EMAIL:
        logger.warning("Email credentials (EMAIL_HOST_USER/EMAIL_HOST_PASSWORD/FROM_EMAIL) not set. Cannot send email alerts.")
        return "failure_no_creds"

    if arr.empty or not pd.api.types.is_numeric_dtype(arr):
        logger.error(f"Cannot send email for {site} {sensor}: Data series is empty or not numeric.")
        return "failure_bad_data"

    msg = EmailMessage()
    msg["From"], msg["To"] = FROM_EMAIL, ", ".join(rcpts)
    val = round(float(arr.iloc[-1]), 3)
    unit_str = UNIT(sensor)
    msg["Subject"] = f"Creek Alert {site} {sensor}: {val}{unit_str}"
    content = f"Site: {site}\nSensor: {sensor}\nReading: {val}{unit_str}"
    if len(arr) > 1:
        content += f"\n48‑h mean: {arr.mean():.2f} ± {arr.std():.2f}{unit_str}"
    msg.set_content(content)
    
    try:
        with smtplib.SMTP("smtp.elasticemail.com", 2525, timeout=25) as s:
            s.login(EMAIL_USER, EMAIL_PASS)
            s.send_message(msg)
        logger.info(f"Email alert sent for {site} {sensor} to {len(rcpts)} recipients.")
        return "success"
    except Exception as e:
        logger.error(f"Failed to send email alert for {site} {sensor}: {e}", exc_info=True)
        return "failure_send_error"

def _send_sms(arr: pd.Series, phones: List[str], site: str, sensor: str):
    if not phones:
        logger.info(f"No phone recipients for alert: Site {site}, Sensor {sensor}. Skipping SMS.")
        return "skipped_no_recipients"
    if not TWILIO_SID or not TWILIO_TOK or not FROM_SMS:
        logger.warning("Twilio credentials (TWILIO_SID/TWILIO_TOKEN/FROM_SMS) not set. Cannot send SMS alerts.")
        return "failure_no_creds"

    if arr.empty or not pd.api.types.is_numeric_dtype(arr):
        logger.error(f"Cannot send SMS for {site} {sensor}: Data series is empty or not numeric.")
        return "failure_bad_data"

    val = round(float(arr.iloc[-1]),3)
    unit_str = UNIT(sensor)
    body = f"Creek Alert {site}\n{sensor}: {val}{unit_str}"
    
    all_sms_successful = True
    try:
        cli = Client(TWILIO_SID, TWILIO_TOK)
        for p_num in phones:
            try:
                # Twilio often requires numbers to start with '+', e.g., '+15551234567'
                if not p_num.startswith('+'):
                    formatted_p_num = f"+{p_num}"  
                    logger.info(f"Prepending '+' to phone number: {p_num} -> {formatted_p_num}")
                else:
                    formatted_p_num = p_num

                cli.messages.create(body=body, from_=FROM_SMS, to=formatted_p_num)
            
                logger.info(f"SMS alert sent for {site} {sensor} to phone: {formatted_p_num}.")
            except Exception as e_sms_ind:
                logger.error(f"Failed to send SMS for {site} {sensor} to phone {p_num}: {e_sms_ind}", exc_info=True)
                all_sms_successful = False
        return "success" if all_sms_successful else "failure_send_error"
    except Exception as e:
        logger.error(f"Failed to send SMS alerts for {site} {sensor}: {e}", exc_info=True)
        return "failure_send_error"

def fire_alerts_task(arr_values: List[float], site: str, sensor: str, emails: List[str], phones: List[str], alert_type: str = "static", rain_pause_applied: bool = False, created_by_user_id: Optional[int] = None, group_obj_id: Optional[int] = None):
    """
    Asynchronously sends alerts and logs the event to the database.
    This function runs in a separate process, so Django needs to be set up again.
    """
    try:
        # Django setup is crucial for each child process to access the ORM
        django.setup()
        # Re-import models and User/Group here to ensure they're available in the child process's scope
        from django.contrib.auth.models import User, Group
        from base.models import AlertEvent
    except RuntimeError as e:
        logger.debug(f"Django already set up in worker process or other non-critical setup issue: {e}")
    except Exception as e:
        logger.error(f"Error setting up Django in alert worker process: {e}", exc_info=True)
        return # Cannot proceed if Django setup fails

    arr = pd.Series(arr_values)
    logger.info(f"Worker {os.getpid()}: Firing alerts for site: {site}, sensor: {sensor}, type: {alert_type}, rain_pause_applied: {rain_pause_applied}")
    
    val = float(arr.iloc[-1]) if not arr.empty else 0.0
    
    detailed_email_status = "pending"
    email_notes_addition = ""
    try:
        if emails:
            detailed_email_status = _send_email(arr, emails, site, sensor)
        else:
            detailed_email_status = "skipped_no_recipients"
    except Exception as e_email_call:
        logger.error(f"Unhandled error calling _send_email for {site} {sensor}: {e_email_call}", exc_info=True)
        detailed_email_status = "failure_exception_calling"
    
    db_email_status = "success" if detailed_email_status == "success" else "failure"
    if detailed_email_status not in ["success", "pending", "skipped_no_recipients"]:
        email_notes_addition = f"Email detail: {detailed_email_status}."
    elif detailed_email_status == "skipped_no_recipients":
        email_notes_addition = "Email: skipped_no_recipients."

    detailed_sms_status = "pending"
    sms_notes_addition = ""
    try:
        if phones:
            detailed_sms_status = _send_sms(arr, phones, site, sensor)
        else:
            detailed_sms_status = "skipped_no_recipients"
    except Exception as e_sms_call:
        logger.error(f"Unhandled error calling _send_sms for {site} {sensor}: {e_sms_call}", exc_info=True)
        detailed_sms_status = "failure_exception_calling"

    db_sms_status = "success" if detailed_sms_status == "success" else "failure"
    if detailed_sms_status not in ["success", "pending", "skipped_no_recipients"]:
        sms_notes_addition = f"SMS detail: {detailed_sms_status}."
    elif detailed_sms_status == "skipped_no_recipients":
        sms_notes_addition = "SMS: skipped_no_recipients."
    
    final_notes = f"Alert triggered ({alert_type}). {email_notes_addition} {sms_notes_addition}".strip()
    if final_notes == f"Alert triggered ({alert_type}).":
        final_notes = f"Alert triggered ({alert_type})"
    elif final_notes.endswith(". ."):
        final_notes = final_notes.replace(". .", ".").strip()
    elif final_notes.endswith(" ."):
        final_notes = final_notes[:-2] + "."

    # Re-fetch User/Group objects in this process, as they cannot be pickled across processes
    current_worker_user = None
    current_worker_group = None
    try:
        if created_by_user_id:
            current_worker_user = User.objects.get(id=created_by_user_id)
    except User.DoesNotExist:
        logger.error(f"Worker {os.getpid()}: created_by_user_id {created_by_user_id} not found for AlertEvent log.")
    except Exception as e:
        logger.error(f"Worker {os.getpid()}: Error re-fetching user {created_by_user_id}: {e}", exc_info=True)

    try:
        if group_obj_id:
            current_worker_group = Group.objects.get(id=group_obj_id)
    except Group.DoesNotExist:
        logger.error(f"Worker {os.getpid()}: group_obj_id {group_obj_id} not found for AlertEvent log.")
    except Exception as e:
        logger.error(f"Worker {os.getpid()}: Error re-fetching group {group_obj_id}: {e}", exc_info=True)

    try:
        log_kwargs = {
            'site_code': site,
            'sensor_type': sensor,
            'alert_type': alert_type,
            'trigger_value': val,
            'email_status': db_email_status,
            'sms_status': db_sms_status,
            'notes': final_notes,
            'created_by_user': current_worker_user, # Use system_user object directly here
            'group_obj': current_worker_group, # Use alerts_group object directly here
            'rain_pause_applied': rain_pause_applied,
        }
        
        AlertEvent.log_event(**log_kwargs)

    except Exception as e_log:
        logger.error(f"CRITICAL: Failed to log alert event to DB for site {site}, sensor {sensor}: {e_log}", exc_info=True)

def handle_async_error(exception, rule_id_for_error):
    logger.error(f"Error in async alert task for rule ID {rule_id_for_error}: {exception}", exc_info=exception)

## 4. MOVING STAT

def moving_stat(series: pd.Series, hrs: int, kind: str) -> float:
    if series.empty:
        logger.warning(f"Moving stat: empty series for kind: {kind}, hrs: {hrs}. Returning 0.0.")
        return 0.0
    
    window_size = int(hrs)
    if window_size <= 0:
        logger.warning(f"Moving stat: invalid window size {window_size}. Using mean of full series.")
        return float(series.mean()) if not series.empty else 0.0

    if kind == "simple moving average":
        if len(series) < window_size:
            logger.debug(f"SMA: Not enough data points ({len(series)}) for window {window_size}. Using mean of available data.")
            return float(series.mean()) if not series.empty else 0.0
        return float(series.rolling(window=window_size, min_periods=1).mean().iloc[-1])
    elif kind == "exponential moving average":
        return float(series.ewm(span=window_size, adjust=False, min_periods=1).mean().iloc[-1])
    
    logger.error(f"Unknown moving stat kind: '{kind}'.")
    raise ValueError(f"Unknown moving stat kind: {kind}")

## 5. MAIN LOOP

def main():

    #watch dog logic
    n = sdnotify.SystemdNotifier()
    
    global ALERT_POOL

    # Set up multiprocessing context and pool
    ctx = multiprocessing.get_context("spawn")
    ALERT_POOL = ctx.Pool(POOL_SIZE, maxtasksperchild=200) # maxtasksperchild recycles workers after this many tasks
    
    # Register a function to close the pool gracefully when the script exits
    def close_pool():
        if ALERT_POOL:
            logger.info("Closing alert pool...")
            ALERT_POOL.close() # Prevents new tasks from being submitted
            ALERT_POOL.join()  # Waits for all current tasks to complete
            logger.info("Alert pool closed.")
    atexit.register(close_pool)

    n.notify("READY=1")
    
    # Fetch system user and group ONCE in the main process
    system_user = None
    alerts_group = None
    try:
        system_user = User.objects.get(username='system_alerts')
        logger.info(f"Fetched system_alerts user: {system_user.username}")
    except User.DoesNotExist:
        logger.error("System alerts user 'system_alerts' not found. AlertEvents logged by daemon will have no creator.")
    except Exception as e:
        logger.error(f"Error fetching system_alerts user: {e}", exc_info=True)

    try:
        alerts_group = Group.objects.get(name='Background Alerts')
        logger.info(f"Fetched Background Alerts group: {alerts_group.name}")
    except Group.DoesNotExist:
        logger.warning("Background Alerts group 'Background Alerts' not found. AlertEvents logged by daemon will not be assigned a group.")
    except Exception as e:
        logger.error(f"Error fetching Background Alerts group: {e}", exc_info=True)

    logger.info(f"Alert multiprocessing pool initialized with {POOL_SIZE} workers.")
    logger.info("Alert daemon starting...")

    ml_model_cache = {} # Cache for trained ML models

    # Main daemon loop
    while True:

        #watch dog logic
        n.notify("WATCHDOG=1")
        
        weather_data_cache_this_cycle = {} # Cache for weather data per cycle
        suppressed_events_to_log_this_cycle = [] # List to log events after transaction commit
        
        try:
            # Use Django's transaction.atomic() to ensure database operations for rules are atomic
            with transaction.atomic(): 
                logger.info("Starting database transaction for rule processing.")
                reactivate_due() # Reactivate expired alert rules

                current_utc_time = timezone.now() # Get current time (timezone-aware)
                
                # Iterate through different types of alert rules
                for rule_type_config in [
                    {"name": "static", "model": StaticThreshold, "site_id_col": "site_code_id"},
                    {"name": "moving", "model": MovingThreshold, "site_id_col": "site_name_id"},
                    {"name": "advanced", "model": AdvancedAlert, "site_id_col": "site_name_id"}
                ]:
                    rule_type_name = rule_type_config["name"]
                    rule_model = rule_type_config["model"]
                    logger.info(f"Checking {rule_type_name} threshold rules...")
                    
                    rules = load_rules(rule_model) # Load rules for the current type

                    for r_dict in rules:
                        r = r_dict # Rule data as a dictionary
                        rule_id_capture = r['id']
                        if not r.get("active"):
                            continue # Skip inactive rules
                        
                        # Determine the sensor type key used in the rule, then map to actual DB column name
                        sensor_type_key = r.get("predict_target") if rule_type_name == "advanced" else r.get("sensor_type")
                        if not sensor_type_key:
                            logger.warning(f"Sensor type/predict_target not defined for {rule_type_name} rule ID: {rule_id_capture}. Skipping.")
                            continue

                        # col_to_check will be the actual MySQL DB column name (e.g., 'Meter_Hydros21_Cond')
                        col_to_check = COL.get(sensor_type_key)
                        if not col_to_check:
                            logger.warning(f"Sensor type '{sensor_type_key}' not found in COL mapping. Cannot determine DataFrame column name. Skipping rule {rule_id_capture}.")
                            continue
                        
                        site_identifier = r.get(rule_type_config["site_id_col"])
                        if not site_identifier:
                            logger.warning(f"Missing site identifier ({rule_type_config['site_id_col']}) for {rule_type_name} rule ID: {rule_id_capture}. Skipping.")
                            continue
                        
                        # --- Apply site_code capitalization fix from get_creek_data.py for loading ---
                        # This ensures email_alerts.py looks for the table with the correct case
                        # for Monitor My Watershed sites (e.g., SCNF010 table).
                        if site_identifier.lower() == 'scnf010':
                            site_identifier_for_loading = 'SCNF010'
                        # Add similar 'elif' for other MMW sites that need specific capitalization
                        else:
                            site_identifier_for_loading = site_identifier

                        logger.info(f"Processing {rule_type_name} rule ID: {rule_id_capture} for site: {site_identifier_for_loading}, sensor: {sensor_type_key}")
                        
                        # Load sensor data for the site (DataFrame columns will be actual DB column names here)
                        df_creek_current_and_historical = load_creek(site_identifier_for_loading) # Use the potentially capitalized site_identifier
                        if df_creek_current_and_historical.empty:
                            logger.warning(f"No data loaded for site '{site_identifier_for_loading}'. Skipping rule {rule_id_capture}.")
                            continue
                        
                        # Verify the expected exact DB column name (col_to_check) is in the loaded DataFrame
                        if col_to_check not in df_creek_current_and_historical.columns:
                            logger.warning(f"Sensor column '{col_to_check}' (mapped from '{sensor_type_key}') not found in data for site '{site_identifier_for_loading}' ({rule_type_name} rule ID: {rule_id_capture}). Available: {df_creek_current_and_historical.columns.tolist()}. Skipping.")
                            continue
                        
                        arr_series = df_creek_current_and_historical[col_to_check].dropna()
                        if arr_series.empty:
                            logger.warning(f"Sensor column '{col_to_check}' is empty after dropna for site '{site_identifier_for_loading}' ({rule_type_name} rule ID: {rule_id_capture}). Skipping.")
                            continue

                        current_value = arr_series.iloc[-1]
                        alert_condition_met = False
                        log_msg_prefix = "" 

                        # --- Apply Static Threshold Logic ---
                        if rule_type_name == "static":
                            lower_bound = r.get("lowerbound")
                            upper_bound = r.get("upperbound")
                            logger.debug(f"Static Rule {rule_id_capture}: Current {current_value}, Lo {lower_bound}, Hi {upper_bound}")
                            if (pd.notna(lower_bound) and current_value <= lower_bound) or \
                               (pd.notna(upper_bound) and current_value >= upper_bound):
                                alert_condition_met = True
                                log_msg_prefix = f"STATIC ALERT THRESHOLD MET! Rule ID: {rule_id_capture}, Site: {site_identifier_for_loading}, Sensor: {sensor_type_key}, Value: {current_value}, Bounds: ({lower_bound}, {upper_bound})"
                            
                        # --- Apply Moving Threshold Logic ---
                        elif rule_type_name == "moving":
                            try:
                                avg_time_param = r.get("average_time")
                                stat_choice = r.get("stat_choice")
                                if avg_time_param is None or stat_choice is None:
                                    raise ValueError("average_time or stat_choice is None")
                                avg_time_param = int(avg_time_param) 
                                est = moving_stat(arr_series, avg_time_param, stat_choice)
                                upperbound_perc = r.get("upperbound") 
                                lowerbound_perc = r.get("lowerbound") 
                                hi_thresh = est * (1 + (float(upperbound_perc) / 100.0)) if upperbound_perc is not None else float('inf')
                                lo_thresh = est * (1 - (float(lowerbound_perc) / 100.0)) if lowerbound_perc is not None else float('-inf')
                                logger.debug(f"Moving Rule {rule_id_capture}: Current {current_value:.2f}, Avg {est:.2f}, Lo Thresh {lo_thresh:.2f}, Hi Thresh {hi_thresh:.2f}")
                                if (current_value <= lo_thresh) or (current_value >= hi_thresh):
                                    alert_condition_met = True
                                    log_msg_prefix = f"MOVING ALERT THRESHOLD MET! Rule ID: {rule_id_capture}, Site: {site_identifier_for_loading}, Sensor: {sensor_type_key}, Value: {current_value:.2f}, Bounds: ({lo_thresh:.2f}, {hi_thresh:.2f}), Avg: {est:.2f}"
                            except (ValueError, TypeError) as e_mov:
                                logger.error(f"Error calculating moving stat for rule ID {rule_id_capture}: {e_mov}. Skipping rule.", exc_info=True)
                                continue
                            
                        # --- Apply Advanced Alert Logic ---
                        elif rule_type_name == "advanced":
                            model_path = os.path.join(MODELS_DIR, f"advanced_alert_{rule_id_capture}.joblib")
                            scaler_path = os.path.join(MODELS_DIR, f"advanced_alert_{rule_id_capture}_scaler.joblib")
                            imputer_path = os.path.join(MODELS_DIR, f"advanced_alert_{rule_id_capture}_imputer.joblib")
                            features_path = os.path.join(MODELS_DIR, f"advanced_alert_{rule_id_capture}_features.joblib")

                            model_data = ml_model_cache.get(rule_id_capture)
                            needs_retrain = False

                            if model_data: # Check cache first
                                last_trained = model_data['last_trained']
                                retrain_freq_days = r.get('retrain_frequency_days', 7)
                                if (current_utc_time - last_trained).days >= retrain_freq_days:
                                    logger.info(f"Advanced Rule {rule_id_capture}: Retraining due. Last trained: {last_trained.isoformat()}. Frequency: {retrain_freq_days} days.")
                                    needs_retrain = True
                            elif os.path.exists(model_path) and os.path.exists(scaler_path) and os.path.exists(imputer_path) and os.path.exists(features_path):
                                # Load from disk if not in cache and files exist
                                try:
                                    model_obj = joblib.load(model_path)
                                    scaler = joblib.load(scaler_path)
                                    imputer = joblib.load(imputer_path)
                                    trained_feature_names = joblib.load(features_path)
                                    ml_model_cache[rule_id_capture] = {
                                        'model': model_obj,
                                        'scaler': scaler,
                                        'imputer': imputer,
                                        'feature_names': trained_feature_names,
                                        'last_trained': current_utc_time # Update last trained time when loaded
                                    }
                                    logger.info(f"Advanced Rule {rule_id_capture}: Loaded model from disk.")
                                except Exception as e:
                                    logger.error(f"Failed to load model files for rule {rule_id_capture}: {e}. Will retrain.", exc_info=True)
                                    needs_retrain = True
                            else:
                                logger.info(f"Advanced Rule {rule_id_capture}: No cached model and no model files found. Training new model.")
                                needs_retrain = True

                            # Fetch weather data for training/prediction if needed
                            location_query = r.get("zipcode")
                            weather_df_for_ml = pd.DataFrame()
                            if location_query and WEATHER_API_KEY:
                                try:
                                    validated_loc = V.s(rain_check_location, "zipcode" if rule_type_name=="advanced" else "city")
                                    if validated_loc in weather_data_cache_this_cycle:
                                        weather_df_for_ml = weather_data_cache_this_cycle[validated_loc]
                                    else:
                                        user_timezone_obj = pytz.timezone(user_tz_str)
                                        current_time_for_weather = current_utc_time.astimezone(user_timezone_obj)
                                        weather_df_for_ml = get_weather_data(current_time_for_weather, validated_loc, WEATHER_API_KEY)
                                        if not weather_df_for_ml.empty:
                                            weather_data_cache_this_cycle[validated_loc] = weather_df_for_ml
                                except pytz.UnknownTimeZoneError:
                                    logger.error(f"Unknown timezone '{user_tz_str}' for rule {rule_id_capture}. Skipping weather features for ML training.")
                                    weather_df_for_ml = pd.DataFrame()
                                except ValueError as ve:
                                    logger.warning(f"Validation error for zipcode '{location_query}' for rule {rule_id_capture}: {ve}. Skipping weather data fetch for ML.")
                                    weather_df_for_ml = pd.DataFrame()
                                except Exception as e_weather_ml:
                                    logger.error(f"Error fetching weather data for ML for rule {rule_id_capture}: {e_weather_ml}", exc_info=True)
                                    weather_df_for_ml = pd.DataFrame()

                            elif not WEATHER_API_KEY and location_query:
                                logger.warning(f"Weather data for rule {rule_id_capture} skipped: WEATHER_API_KEY not set, but location '{location_query}' is configured.")
                            else:
                                logger.info(f"Weather data not fetched for rule {rule_id_capture}: No zipcode or API key configured.")
                                
                            if needs_retrain:
                                trained_assets = train_model(r, site_identifier, df_creek_current_and_historical, weather_df_for_ml)
                                if trained_assets:
                                    model_obj, scaler, imputer, trained_feature_names = trained_assets
                                    ml_model_cache[rule_id_capture] = {
                                        'model': model_obj,
                                        'scaler': scaler,
                                        'imputer': imputer,
                                        'feature_names': trained_feature_names,
                                        'last_trained': current_utc_time
                                    }
                                    try:
                                        joblib.dump(model_obj, model_path)
                                        joblib.dump(scaler, scaler_path)
                                        joblib.dump(imputer, imputer_path)
                                        joblib.dump(trained_feature_names, features_path)
                                        logger.info(f"Advanced Rule {rule_id_capture}: Model assets saved to disk.")
                                    except Exception as e_save:
                                        logger.error(f"Failed to save model assets for rule {rule_id_capture}: {e_save}", exc_info=True)
                                else:
                                    logger.warning(f"Advanced Rule {rule_id_capture}: Model training failed. Cannot evaluate alert.")
                                    continue

                            if rule_id_capture in ml_model_cache:
                                model_obj = ml_model_cache[rule_id_capture]['model']
                                scaler = ml_model_cache[rule_id_capture]['scaler']
                                imputer = ml_model_cache[rule_id_capture]['imputer']
                                trained_feature_names = ml_model_cache[rule_id_capture]['feature_names']

                                # Predict and check alert condition for advanced rules
                                alert_condition_met, log_msg_prefix, predicted_value = predict_and_check_advanced_alert(
                                    r, df_creek_current_and_historical, weather_df_for_ml, model_obj, scaler, imputer, trained_feature_names
                                )
                            else:
                                logger.warning(f"Advanced Rule {rule_id_capture}: No trained model available. Skipping alert evaluation.")
                                continue

                        # --- Common Alert Firing/Suppression Logic ---
                        if alert_condition_met:
                            rain_pause_active = False
                            rain_notes_for_suppression = "Rain check not applicable or not performed."

                            if rule_type_name == "advanced":
                                rain_check_location = r.get("zipcode")
                            else:
                                rain_check_location = r.get("city")
                            
                            post_pause_hours_val = r.get("post_rain_pause")
                            pre_pause_hours_val = r.get("pre_rain_pause")    
                            user_tz_str = r.get("user_timezone_str", "UTC") # Default to UTC if not specified
                            
                            post_pause_hours = None
                            pre_pause_hours = None
                            try:
                                if post_pause_hours_val is not None: post_pause_hours = float(post_pause_hours_val)
                                if pre_pause_hours_val is not None: pre_pause_hours = float(pre_pause_hours_val)
                            except (ValueError, TypeError):
                                logger.warning(f"Invalid rain pause hours for rule {rule_id_capture}. Post: '{post_pause_hours_val}', Pre: '{pre_pause_hours_val}'. Rain check skipped.")
                                rain_check_location = None # Disable rain check if values are invalid

                            if WEATHER_API_KEY and rain_check_location and (post_pause_hours is not None or pre_pause_hours is not None):
                                weather_df_for_pause_check = pd.DataFrame()
                                try:
                                    validated_loc = V.s(rain_check_location, "zipcode" if rule_type_name=="advanced" else "city")
                                    if validated_loc in weather_data_cache_this_cycle:
                                        weather_df_for_pause_check = weather_data_cache_this_cycle[validated_loc]
                                    else:
                                        user_timezone_obj = pytz.timezone(user_tz_str)
                                        current_time_for_weather = current_utc_time.astimezone(user_timezone_obj)
                                        weather_df_for_pause_check = get_weather_data(current_time_for_weather, validated_loc, WEATHER_API_KEY)
                                        if not weather_df_for_pause_check.empty:
                                            weather_data_cache_this_cycle[validated_loc] = weather_df_for_pause_check
                                except pytz.UnknownTimeZoneError:
                                    logger.error(f"Unknown timezone '{user_tz_str}' for rule {rule_id_capture}. Skipping rain check due to invalid timezone.")
                                    rain_notes_for_suppression = f"Invalid timezone '{user_tz_str}'."
                                    weather_df_for_pause_check = pd.DataFrame() # Ensure it's empty to skip rain check
                                except ValueError as ve_loc:
                                    logger.error(f"Location validation error for rule {rule_id_capture}: {ve_loc}. Skipping rain check.")
                                    rain_notes_for_suppression = f"Location validation error: {ve_loc}."
                                    weather_df_for_pause_check = pd.DataFrame() # Ensure it's empty
                                except Exception as e_weather:
                                    logger.error(f"Error during weather data fetch for pause check for rule {rule_id_capture}: {e_weather}", exc_info=True)
                                    rain_notes_for_suppression = f"Weather check system error: {e_weather}."
                                    weather_df_for_pause_check = pd.DataFrame() # Ensure it's empty
                                    
                                if not weather_df_for_pause_check.empty and 'rain_mm' in weather_df_for_pause_check.columns:
                                    # Rename 'rain_mm' to 'Precipitation_mm' for the rain check functions
                                    temp_rain_df_for_check = weather_df_for_pause_check.copy()
                                    if 'rain_mm' in temp_rain_df_for_check.columns:
                                        temp_rain_df_for_check.rename(columns={'rain_mm': 'Precipitation_mm'}, inplace=True)

                                    time_since_last_rain_delta = get_time_since_last_rain(temp_rain_df_for_check, current_utc_time)
                                    time_until_next_rain_delta = get_time_until_next_rain(temp_rain_df_for_check, current_utc_time)
                                    tslr_hours = (time_since_last_rain_delta.total_seconds() / 3600.0) if time_since_last_rain_delta else float('inf')
                                    tunr_hours = (time_until_next_rain_delta.total_seconds() / 3600.0) if time_until_next_rain_delta else float('inf')
                                    rain_notes_for_suppression = f"Last rain: {tslr_hours:.2f}h ago, Next rain: {tunr_hours:.2f}h. Config: Post={post_pause_hours}h, Pre={pre_pause_hours}h."
                                    logger.debug(f"Rule {rule_id_capture}: Location '{validated_loc}', User TZ '{user_tz_str}'. Rain check: {rain_notes_for_suppression}")
                                    if post_pause_hours is not None and tslr_hours <= post_pause_hours:
                                        rain_pause_active = True
                                        logger.info(f"Rain pause determined ACTIVE for rule {rule_id_capture} (Site: {site_identifier_for_loading}): Last rain {tslr_hours:.2f}h ago <= post-rain pause {post_pause_hours}h.")
                                    elif pre_pause_hours is not None and tunr_hours <= pre_pause_hours:    
                                        rain_pause_active = True
                                        logger.info(f"Rain pause determined ACTIVE for rule {rule_id_capture} (Site: {site_identifier_for_loading}): Next rain in {tunr_hours:.2f}h <= pre-rain pause {pre_pause_hours}h.")
                                    else:    
                                        logger.info(f"Rain pause NOT ACTIVE for rule {rule_id_capture} (Site: {site_identifier_for_loading}): Rain conditions outside pause window. {rain_notes_for_suppression}")
                                else:
                                    logger.warning(f"Rain data is empty or 'rain_mm' column missing for location '{validated_loc}' for rule {rule_id_capture}. Rain check leads to no pause.")
                                    rain_notes_for_suppression = f"Rain data unavailable or incomplete for {validated_loc}."

                            elif not WEATHER_API_KEY and rain_check_location :    
                                logger.warning(f"Rain check for rule {rule_id_capture} skipped: WEATHER_API_KEY not set, but location '{rain_check_location}' is configured.")
                                rain_notes_for_suppression = "Weather API key not configured for rain check."
                            elif not rain_check_location:
                                logger.info(f"Rain check for rule {rule_id_capture} skipped: No location configured.")
                                rain_notes_for_suppression = "No location configured for rain check."

                            if rain_pause_active:
                                logger.warning(f"{log_msg_prefix} - BUT ALERT PAUSED due to rain conditions.")
                                event_data_to_log = {
                                    "site_code": site_identifier_for_loading, "sensor_type": sensor_type_key,
                                    "alert_type": f"{rule_type_name}_rain_suppressed",
                                    "trigger_value": current_value, "rain_pause_applied": True,
                                    "email_status": "N/A", "sms_status": "N/A",
                                    "notes": f"Alert threshold met but suppressed by rain. {rain_notes_for_suppression}".strip(),
                                    "created_by_user": system_user, # Passed from main process
                                    "group_obj": alerts_group # Passed from main process
                                    }
                                suppressed_events_to_log_this_cycle.append(event_data_to_log)
                            else:
                                logger.warning(log_msg_prefix + " - FIRING ALERT.")
                                # Submit alert firing to the multiprocessing pool
                                ALERT_POOL.apply_async(
                                    fire_alerts_task,
                                    args=(
                                        arr_series.tolist(), site_identifier_for_loading, sensor_type_key,
                                        V.email_list(r.get("email_list", "")),
                                        V.phone_list(r.get("text_list", "")),
                                        rule_type_name, False, # rain_pause_applied is False if not suppressed
                                        system_user.id if system_user else None, # Pass user ID, not object
                                        alerts_group.id if alerts_group else None # Pass group ID, not object
                                    ),
                                    callback=(lambda rid, rt: lambda res: logger.info(f"Async {rt} alert task for rule ID {rid} completed."))(rule_id_capture, rule_type_name),
                                    error_callback=(lambda rid, rt: lambda e: handle_async_error(e, f"{rt} rule ID {rid}"))(rule_id_capture, rule_type_name)
                                )
                                # Deactivate rule after firing alert
                                cd_minutes_key = "minutes_between_consecutive_alerts" if rule_type_name == "static" else \
                                                     ("time_between_alerts" if rule_type_name == "moving" else "hours_between_alerts")
                                cd = r.get(cd_minutes_key)
                                try: cd = int(cd) if cd is not None else 0
                                except (ValueError, TypeError):
                                    logger.warning(f"Invalid cooldown '{cd}' for rule {rule_id_capture}. Defaulting to 0."); cd = 0
                                
                                if rule_type_name == "advanced":
                                    react_dt = timezone.now() + timedelta(hours=cd)
                                else:
                                    react_dt = timezone.now() + timedelta(minutes=cd)
                                    
                                # Update the rule's 'active' and 'reactivate_at' fields using Django ORM
                                rule_obj = rule_model.objects.get(id=rule_id_capture)
                                rule_obj.active = False
                                rule_obj.reactivate_at = react_dt
                                rule_obj.save()
                                logger.info(f"{rule_type_name.capitalize()} rule ID {rule_id_capture} deactivated. Reactivate at: {react_dt.isoformat()}")
                        else:
                            logger.debug(f"{rule_type_name.capitalize()} rule ID {rule_id_capture} conditions not met. Rain check not performed.")
                            
            # All rule processing in this cycle is committed or rolled back atomically
            logger.info("DB changes for rules (deactivations/reactivations) committed.")

            # Log suppressed events AFTER the main transaction commits
            if suppressed_events_to_log_this_cycle:
                logger.info(f"Logging {len(suppressed_events_to_log_this_cycle)} deferred suppressed alert events (post-commit)...")
                for event_data in suppressed_events_to_log_this_cycle:
                    try:
                        # Call log_event directly for suppressed events (not async pool)
                        AlertEvent.log_event(
                            site_code=event_data['site_code'],
                            sensor_type=event_data['sensor_type'],
                            alert_type=event_data['alert_type'],
                            trigger_value=event_data['trigger_value'],
                            rain_pause_applied=event_data['rain_pause_applied'],
                            email_status=event_data['email_status'],
                            sms_status=event_data['sms_status'],
                            notes=event_data['notes'],
                            created_by_user=system_user, # Use system_user object directly here
                            group_obj=alerts_group # Use alerts_group object directly here
                        )
                    except Exception as e_log_deferred:
                        logger.error(f"CRITICAL: Deferred logging of suppressed event failed for site {event_data.get('site_code')}: {e_log_deferred}", exc_info=True)

        except Exception as main_cycle_err:
            logger.critical(f"Unhandled exception in rule processing cycle: {main_cycle_err}", exc_info=True)
            # transaction.atomic() handles rollback automatically on exception, no need for manual conn.rollback()

        logger.info(f"Cycle complete. Sleeping for {SLEEP} seconds...")
        time.sleep(SLEEP)

# --- This block calls the main() function and handles its exit ---
if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Shutdown requested via KeyboardInterrupt; exiting cleanly (status 0).")
        sys.exit(0)
    except Exception as e:
        logger.critical(f"Application crashed due to unhandled exception in __main__: {e}", exc_info=True)
        sys.exit(1)
