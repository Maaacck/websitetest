import os
import sys
import time
import re
import uuid
import sdnotify
import json
import pytz
import signal
import secrets
import logging
import requests
import multiprocessing
import pandas as pd
import numpy as np
from pathlib import Path
from dotenv import load_dotenv
from typing import List, Dict, Tuple, Any, Optional, Union
from datetime import datetime as dt_class, timedelta
from datetime import timezone as dt_timezone

from functools import wraps, partial
from contextlib import contextmanager
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from bs4 import BeautifulSoup
import atexit

# --- MySQL specific imports ---
import mysql.connector
from mysql.connector import Error as MySQLError

# --- Django Setup ---
# This block must come BEFORE any Django model imports
# We still need Django setup for fetching SensorDetails configs from the DB
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = script_dir # Assuming project root is the same as script_dir for simplicity. Adjust if not.
sys.path.insert(0, project_root)
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'app.settings')
import django
django.setup()

# --- Django Model Imports (after setup) ---
# We only need SensorDetails for fetching configs, not SensorReading for writing
from base.models import SensorDetails

print('Starting get_creek_data.py...')
load_dotenv()

# --- Constants ---
WEB_SCRAPE_POOL_SIZE = int(os.getenv("GET_CREEK_WEB_SCRAPE_POOL_SIZE", 1))
API_POOL_SIZE = int(os.getenv("GET_CREEK_API_POOL_SIZE", 2))

MAX_TASKS_PER_CHILD = int(os.getenv("GET_CREEK_MAX_TASKS_PER_CHILD", 50))
MAIN_LOOP_SLEEP_SECONDS = int(os.getenv("GET_CREEK_MAIN_LOOP_SLEEP", 20))
SCHEDULED_RESTART_HOURS = int(os.getenv("GET_CREEK_SCHEDULED_RESTART", 0))

MAX_RETRIES_DB = 3 # Retries for MySQL operations
DEFAULT_REQUEST_TIMEOUT_SECONDS = 90
DATABASE_TIMEOUT_SECONDS = 30 # Connection timeout for MySQL

# --- Global Pool Variables ---
WEB_SCRAPE_POOL: Optional[multiprocessing.Pool] = None
API_POOL: Optional[multiprocessing.Pool] = None

SITE_FETCH_TRACKER: Dict[str, Dict[str, Any]] = {}

# --- Logging Configuration ---
log_file_path = Path(__file__).parent / 'get_creek_data_pooled.log'
if not logging.getLogger().hasHandlers():
    logging.basicConfig(
        level=logging.INFO, # Reverted to INFO for normal operation
        format='%(asctime)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(process)d - %(threadName)s - %(message)s',
        handlers=[
            logging.FileHandler(log_file_path, mode='a'),
            logging.StreamHandler(sys.stdout)
        ]
    )
logger = logging.getLogger(__name__)

# --- Selenium Import and Availability Check (if using Balance Hydro) ---
SELENIUM_AVAILABLE = False
# Assuming chrome_config.py exists and provides these paths
try:
    from selenium import webdriver
    from selenium.webdriver.chrome.service import Service
    from selenium.webdriver.common.by import By
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC
    from chrome_config import chrome_binary_path, chromedriver_path # Import paths
    if not Path(chrome_binary_path).exists() or not Path(chromedriver_path).exists():
        logger.warning(f"Chrome binary or ChromeDriver not found at specified paths. Selenium will not be available. Binary: {chrome_binary_path}, Driver: {chromedriver_path}")
    else:
        SELENIUM_AVAILABLE = True
        logger.info("Selenium libraries and paths configured successfully.")
except ImportError:
    logger.warning("Selenium libraries (selenium, webdriver_manager) not found. BalanceHydro (web scraping) data source will not be available.")
except Exception as e:
    logger.error(f"Error during Selenium import or setup: {e}. BalanceHydro (web scraping) data source will not be available.", exc_info=True)


# --- HTTP Session ---
class TimeoutHTTPAdapter(HTTPAdapter):
    def __init__(self, *args, **kwargs):
        self.timeout = DEFAULT_REQUEST_TIMEOUT_SECONDS
        if "timeout" in kwargs: self.timeout = kwargs.pop("timeout")
        super().__init__(*args, **kwargs)

    def send(self, request, **kwargs):
        kwargs.setdefault("timeout", self.timeout)
        return super().send(request, **kwargs)

def create_secure_session() -> requests.Session:
    session = requests.Session()
    session.verify = True
    retry_strategy = Retry(
        total=3,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
        backoff_factor=1,
        respect_retry_after_header=True
    )
    adapter = TimeoutHTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

# --- Data Fetching Functions for Specific Sources ---

def fetch_data_monitor_my_watershed(
    site_code: str,
    site_timezone: str,
    session: requests.Session
) -> Tuple[List[pd.DataFrame], str]:
    task_pid = os.getpid()
    logger.info(f"[{site_code}@{task_pid}] Fetching MMW data.")

    # These are the *MMW API variable codes*, they will become column names in the DataFrame.
    var_codes = [
        "Meter_Hydros21_Cond", "Meter_Hydros21_Depth", "Meter_Hydros21_Temp",
        "EnviroDIY_Mayfly_Batt", "TE_TR-525USW_Precip_5minTotal",
        "Sensirion_SHT40_Humidity", "Sensirion_SHT40_Temperature",
        "AOSong_AM2315C_Temp", "AOSong_AM2315C_Humidity"
    ]
    dfs: List[pd.DataFrame] = []

    now_utc    = dt_class.now(pytz.utc)
    start_date = now_utc - timedelta(days=2) # Fetch last 48 hours for broader check
    end_date   = now_utc + timedelta(hours=1) # Include a small buffer into future
    tsv_url    = "https://monitormywatershed.org/dataloader/ajax/"

    def _post(payload: Dict[str, Any]) -> Any:
        r = session.post(tsv_url,
                         data={"request_data": json.dumps(payload)},
                         timeout=DEFAULT_REQUEST_TIMEOUT_SECONDS)
        
        # --- DETAILED DEBUG LOGGING FOR API CALLS (keep for more complex issues) ---
        # logger.debug(f"[{site_code}@{task_pid}] MMW API Request URL: {tsv_url}")
        # logger.debug(f"[{site_code}@{task_pid}] MMW API Request Payload: {json.dumps(payload)}")
        # logger.debug(f"[{site_code}@{task_pid}] MMW API Response Status: {r.status_code}")
        # logger.debug(f"[{site_code}@{task_pid}] MMW API Response Headers: {r.headers}")
        # logger.debug(f"[{site_code}@{task_pid}] MMW API Response Body: {r.text[:1000]}...") # Log beginning of body
        # --- END DETAILED DEBUG LOGGING ---

        r.raise_for_status() # Raise HTTPError for bad responses (4xx or 5xx)
        return r.json()

    try:
        # Timezone calculation (standard offset)
        tz = pytz.timezone(site_timezone)
        jan_1      = dt_class(now_utc.year, 1, 15) # A winter date to get standard offset
        std_offset = abs(int(tz.utcoffset(jan_1).total_seconds() // 3600))
        logger.info(f"[{site_code}@{task_pid}] Standard timezone offset = {std_offset} h for {site_timezone}")

        for var_code in var_codes:
            logger.info(f"[{site_code}@{task_pid}] Attempting to fetch metadata for variable: {var_code}")
            # 1) metadata fetch ------------------------------------------------
            try:
                meta_payload = {
                    "method": "get_sampling_feature_metadata",
                    "sampling_feature_code": site_code # Use the site_code as provided
                }
                meta_raw = _post(meta_payload)
                # logger.debug(f"[{site_code}@{task_pid}] MMW Meta RAW for {var_code}: {meta_raw}")
            except Exception as e:
                logger.warning(f"[{site_code}@{task_pid}] MMW metadata error for {var_code}: {e}")
                continue

            if isinstance(meta_raw, str):
                try:
                    meta_raw = json.loads(meta_raw)
                except json.JSONDecodeError:
                    logger.warning(f"[{site_code}@{task_pid}] MMW: Failed to decode JSON for {var_code} metadata. Raw: {meta_raw[:200]}")
                    continue
            
            # Ensure meta_raw is a list for iteration, even if single dict returned
            meta_data_list = meta_raw if isinstance(meta_raw, list) else [meta_raw]

            # Find the resultid using the variablecode as provided by MMW
            result_id = next((m.get("resultid") for m in meta_data_list if isinstance(m, dict) and m.get("variablecode") == var_code), None)

            # logger.debug(f"[{site_code}@{task_pid}] MMW: Result ID '{result_id}' found for variable '{var_code}'.")
            if not result_id:
                logger.debug(f"[{site_code}@{task_pid}] MMW: No resultid found for variable '{var_code}'. Skipping timeseries fetch for this variable.")
                continue

            logger.info(f"[{site_code}@{task_pid}] Attempting to fetch timeseries for variable: {var_code} (ResultID: {result_id})")
            # 2) timeseries fetch ---------------------------------------------
            try:
                timeseries_payload = {
                    "method": "get_result_timeseries",
                    "resultid": str(result_id),
                    "start_date": start_date.isoformat(),
                    "end_date":   end_date.isoformat()
                }
                # logger.debug(f"[{site_code}@{task_pid}] Timeseries query range: {start_date.isoformat()} to {end_date.isoformat()}")
                ts_raw = _post(timeseries_payload)
                # logger.debug(f"[{site_code}@{task_pid}] MMW Timeseries RAW for {var_code}: {ts_raw}")
            except Exception as e:
                logger.warning(f"[{site_code}@{task_pid}] MMW data error for {var_code}: {e}")
                continue

            if isinstance(ts_raw, str):
                try:
                    ts_raw = json.loads(ts_raw)
                except json.JSONDecodeError:
                    logger.warning(f"[{site_code}@{task_pid}] MMW: Failed to decode JSON for {var_code} timeseries. Raw: {ts_raw[:200]}")
                    continue

            df = pd.DataFrame(ts_raw)
            if df.empty or {"valuedatetime", "datavalue"} - set(df.columns):
                logger.warning(f"[{site_code}@{task_pid}] MMW: Empty or malformed DataFrame for {var_code} after API call. Skipping.")
                continue

            # 3) timestamp correction and column renaming ----------------------------------
            # Convert MMW epoch milliseconds to UTC datetime
            df["timestamp"] = pd.to_datetime(df["valuedatetime"], unit="ms", utc=True)
            # Apply the standard offset to align with local perception or specific MMW interpretation logic
            df["timestamp"] += pd.to_timedelta(std_offset, unit="h") 
            
            df = df.dropna(subset=["timestamp"])
            if df.empty:
                logger.warning(f"[{site_code}@{task_pid}] MMW: DataFrame empty after timestamp processing for {var_code}. Skipping.")
                continue

            # Rename the 'datavalue' column to the MMW variable code
            final_df = df[["timestamp", "datavalue"]].rename(columns={"datavalue": var_code})
            # logger.debug(f"[{site_code}@{task_pid}] Fetched {len(final_df)} rows for {var_code}. Sample:\n{final_df.head().to_string()}")
            dfs.append(final_df)

        return dfs, "success" if dfs else "no_data_collected"

    except Exception as e:
        logger.error(f"[{site_code}@{task_pid}] MMW critical fetch error: {e}", exc_info=True)
        return [], f"fetch_error: {e}"

# NEW FUNCTION: Extract Sensor ID from PurpleAir URL
def extract_purpleair_id(url: str) -> Optional[str]:
    """Extracts numeric ID from a PurpleAir map URL."""
    match = re.search(r"select=(\d+)", url)
    return match.group(1) if match else None

# NEW FUNCTION: fetch_data_purpleair
def fetch_data_purpleair(
    sensor_id: str,
    site_code: str,
    session: requests.Session
) -> Tuple[List[pd.DataFrame], str]:
    """
    Fetches data from PurpleAir API for a given sensor ID, including
    all specified air quality and environmental fields.
    """
    task_pid = os.getpid()
    logger.info(f"[{site_code}@{task_pid}] Fetching PurpleAir data for sensor ID: {sensor_id}.")

    url = f"https://api.purpleair.com/v1/sensors/{sensor_id}"
    headers = {"X-API-Key": os.getenv("PURPLEAIR_API_KEY")}

    # These are the *API* field names. They will be renamed to the desired
    # MySQL column names later.
    requested_fields = [
        "pm1.0_atm", "pm2.5_atm", "pm10.0_atm",
        "pm1.0_cf_1", "pm2.5_cf_1", "pm10.0_cf_1",
        "pm2.5_alt",
        "temperature", # This is in Fahrenheit from PurpleAir API
        "humidity",
        "pressure",
        "voc"
    ]
    params = {"fields": ",".join(requested_fields)}

    try:
        response = session.get(url, headers=headers, params=params, timeout=DEFAULT_REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        data = response.json()["sensor"]
        
        df = pd.DataFrame([data])
        # PurpleAir API gives `last_seen` in seconds, use current UTC time for observation
        df["timestamp"] = dt_class.now(dt_timezone.utc)
        
        # --- Temperature Conversion (Fahrenheit to Celsius) ---
        if 'temperature' in df.columns and pd.to_numeric(df['temperature'], errors='coerce').notna().any():
            df['temperature_celsius'] = (pd.to_numeric(df['temperature']) - 32) * 5/9
            logger.debug(f"[{site_code}@{task_pid}] Converted temperature from {df['temperature'].iloc[0]}F to {df['temperature_celsius'].iloc[0]}C")
        else:
            df['temperature_celsius'] = np.nan
            logger.warning(f"[{site_code}@{task_pid}] No valid temperature data found for conversion for sensor {sensor_id}.")

        # --- Define Column Mapping for Saving to DB (direct MySQL column names) ---
        column_mapping = {
            'pm1.0_atm': 'PurpleAir_PM1_0_ATM',
            'pm2.5_atm': 'PurpleAir_PM2_5_ATM',
            'pm10.0_atm': 'PurpleAir_PM10_0_ATM',
            'pm1.0_cf_1': 'PurpleAir_PM1_0_CF1',
            'pm2.5_cf_1': 'PurpleAir_PM2_5_CF1',
            'pm10.0_cf_1': 'PurpleAir_PM10_0_CF1',
            'pm2.5_alt': 'PurpleAir_PM2_5_ALT',
            'temperature_celsius': 'PurpleAir_Temperature_C',
            'humidity': 'PurpleAir_Humidity_Percent',
            'pressure': 'PurpleAir_Pressure_mbar',
            'voc': 'PurpleAir_VOC'
        }
        
        # Apply the renaming and drop original 'temperature' column
        df = df.rename(columns=column_mapping).drop(columns=['temperature'], errors='ignore')

        # Convert all newly mapped columns to numeric, coercing errors to NaN
        for col_db_name in column_mapping.values():
            if col_db_name in df.columns:
                df[col_db_name] = pd.to_numeric(df[col_db_name], errors='coerce')
        
        df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)

        logger.info(f"[✓] {site_code}: PurpleAir data fetched for sensor ID {sensor_id}. {len(df)} rows.")
        # logger.debug(f"PurpleAir DataFrame head:\n{df.head().to_string()}")
        return [df], f"[✓] {site_code}: PurpleAir data fetched"
    except requests.exceptions.Timeout:
        logger.error(f"[✗] {site_code} PurpleAir fetch failed: Request timed out.", exc_info=True)
        return [], f"[✗] {site_code} PurpleAir fetch failed: Request timed out."
    except requests.exceptions.RequestException as e:
        logger.error(f"[✗] {site_code} PurpleAir fetch failed (HTTP/Network error): {e}", exc_info=True)
        return [], f"[✗] {site_code} PurpleAir fetch failed (HTTP/Network error): {e}"
    except KeyError as e:
        logger.error(f"[✗] {site_code} PurpleAir fetch failed (JSON structure error or missing key): {e}", exc_info=True)
        return [], f"[✗] {site_code} PurpleAir fetch failed (JSON structure error or missing key): {e}"
    except Exception as e:
        logger.error(f"[✗] {site_code} PurpleAir fetch failed (General error): {e}", exc_info=True)
        return [], f"[✗] {site_code} PurpleAir fetch failed (General error): {e}"

def fetch_data_balance_hydro(site_code: str, site_timezone: str, data_url: str) -> Tuple[List[pd.DataFrame], str]:
    if not SELENIUM_AVAILABLE:
        logger.error(f"[{site_code}] Selenium is not available. Cannot fetch data from BalanceHydro.")
        return [], "selenium_not_available"

    task_pid = os.getpid()
    logger.info(f"[{site_code}@{task_pid}] Fetching data from BalanceHydro (URL: {data_url}) using Selenium + BeautifulSoup.")

    chrome_options = Options()
    chrome_options.add_argument('--headless')
    chrome_options.add_argument('--no-sandbox')
    chrome_options.add_argument('--disable-dev-shm-usage')
    chrome_options.add_argument('--disable-gpu')
    chrome_options.add_argument('--log-level=3')
    chrome_options.add_experimental_option('excludeSwitches', ['enable-logging'])

    driver = None
    try:
        service = Service(executable_path=chromedriver_path)
        chrome_options.binary_location = chrome_binary_path
        driver = webdriver.Chrome(service=service, options=chrome_options)
        logger.debug(f"[{site_code}@{task_pid}] Chrome driver initialized for BalanceHydro.")
        
        driver.get(data_url)
        logger.debug(f"[{site_code}@{task_pid}] Navigated to {data_url}.")

        try:
            wait = WebDriverWait(driver, 45)

            logger.info(f"[{site_code}@{task_pid}] Dynamically looking for '15 Minute Data' header.")
            
            table_header_xpath = "//h5[starts-with(normalize-space(.), '15 Minute Data') or starts-with(normalize-space(.), '15-minute Data')]"
            
            header_15min_element = wait.until(
                EC.presence_of_element_located((By.XPATH, table_header_xpath))
            )
            logger.debug(f"[{site_code}@{task_pid}] 15-min header found: '{header_15min_element.text.strip()}'.")

            logger.info(f"[{site_code}@{task_pid}] Waiting for <table> element within 'fifteen-minute-data-table' div.")
            
            target_table_locator = (By.CSS_SELECTOR, "div.fifteen-minute-data-table table")
            wait.until(EC.presence_of_element_located(target_table_locator))
            
            wait.until(EC.visibility_of_all_elements_located((By.CSS_SELECTOR, "div.fifteen-minute-data-table table tbody tr")))
            
            logger.info(f"[{site_code}@{task_pid}] Successfully located and confirmed content in the '15-minute Data' table using Selenium wait conditions.")

            html_content_after_load = driver.page_source

        except Exception as e_wait:
            logger.error(f"[{site_code}@{task_pid}] BalanceHydro: Timed out waiting for the '15-minute Data' table content: {e_wait}", exc_info=True)
            return [], "timeout_or_15min_table_not_found"

        logger.info(f"[{site_code}@{task_pid}] Parsing HTML with BeautifulSoup.")
        soup = BeautifulSoup(html_content_after_load, 'html.parser')

        target_table_bs = soup.select_one("div.fifteen-minute-data-table table")

        if not target_table_bs:
            logger.error(f"[{site_code}@{task_pid}] BeautifulSoup could not find the '15-minute data table' after Selenium loaded it. Check CSS selector or page structure.")
            return [], "bs4_table_not_found"

        logger.info(f"[{site_code}@{task_pid}] BeautifulSoup found the table. Extracting rows and headers.")

        headers = []
        header_row_tag = target_table_bs.find('thead')
        if header_row_tag:
            headers = [th.get_text(strip=True).replace('\n', ' ') for th in header_row_tag.find('tr').find_all('th')]
        else:
            logger.warning(f"[{site_code}@{task_pid}] No thead found in 15-minute table with BeautifulSoup. Attempting to extract headers from first data row.")
            first_data_row = target_table_bs.find('tbody').find('tr')
            if first_data_row:
                headers = [td.get_text(strip=True).replace('\n', ' ') for td in first_data_row.find_all('td')]
                logger.warning(f"[{site_code}@{task_pid}] Headers derived from first data row: {headers}")
            else:
                logger.error(f"[{site_code}@{task_pid}] No header or data rows found in 15-minute table with BeautifulSoup. Cannot extract headers.")
                return [], "no_headers_or_data_rows_found"

        logger.info(f"[{site_code}@{task_pid}] Headers extracted by BS4: {headers}")

        data = []
        tbody_rows = target_table_bs.find('tbody').find_all('tr')
        start_data_row_index = 0
        if not header_row_tag and tbody_rows:
            start_data_row_index = 1
            logger.debug(f"[{site_code}@{task_pid}] Skipping first tbody row as it was used for headers.")

        for i, row_bs in enumerate(tbody_rows[start_data_row_index:]):
            cells_bs = row_bs.find_all('td')
            if not cells_bs:
                logger.debug(f"[{site_code}@{task_pid}] BS4: Skipping empty or non-data row {i + start_data_row_index}.")
                continue
            
            row_data = [cell.get_text(strip=True) for cell in cells_bs]
            
            if i < 10:
                logger.debug(f"[{site_code}@{task_pid}] BS4 Row {i+1} raw data: {row_data}")

            if len(row_data) != len(headers):
                logger.warning(f"[{site_code}@{task_pid}] BS4: Mismatched column count in row {i + start_data_row_index}. Expected {len(headers)}, got {len(row_data)}. Data: {row_data}")
                continue
            data.append(row_data)

        logger.info(f"[{site_code}@{task_pid}] Total valid 15-minute data rows extracted by BS4: {len(data)}")

        if not data:
            logger.info(f"[{site_code}@{task_pid}] No 15-minute data was extracted by BeautifulSoup from table rows. Status: no_15min_data_extracted_bs4")
            return [], "no_15min_data_extracted_bs4"

        try:
            df = pd.DataFrame(data, columns=headers)
            # logger.debug("[DEBUG] Raw BalanceHydro scraped 15-minute data sample (via BS4):")
            # logger.debug(df.head().to_string())
        except Exception as e:
            logger.error(f"[{site_code}@{task_pid}] Failed to create DataFrame for 15-minute Data (via BS4): {e}", exc_info=True)
            return [], "dataframe_creation_failed_bs4"

        # --- Unit Conversion and Renaming to desired MySQL column names ---
        try:
            if 'Date' in df.columns and 'Time' in df.columns:
                df['datetime_str'] = df['Date'] + ' ' + df['Time']
                df['timestamp'] = pd.to_datetime(df['datetime_str'], format='%b %d, %Y %H:%M:%S', errors='coerce')
                
                tz = pytz.timezone(site_timezone)
                df['timestamp'] = df['timestamp'].dt.tz_localize(tz, ambiguous='NaT', nonexistent='NaT')
                df['timestamp'] = df['timestamp'].dt.tz_convert('UTC')
                logger.debug(f"[{site_code}@{task_pid}] BalanceHydro: Converted {len(df)} timestamps from {site_timezone} to UTC (15-min Data).")
            else:
                logger.error(f"[{site_code}@{task_pid}] BalanceHydro: 'Date' or 'Time' columns not found in scraped 15-min data. Cannot process timestamps.")
                return [], "timestamp_columns_missing"

        except pytz.UnknownTimeZoneError:
            logger.error(f"[{site_code}@{task_pid}] BalanceHydro: Unknown timezone '{site_timezone}' configured. Attempting UTC interpretation for timestamps (15-min Data).")
            df['timestamp'] = pd.to_datetime(df['datetime_str'], format='%b %d, %Y %H:%M:%S', utc=True, errors='coerce')
        except Exception as e:
            logger.error(f"[{site_code}@{task_pid}] BalanceHydro: Error parsing or localizing timestamp for 15-min Data: {e}", exc_info=True)
            return [], "timestamp_parsing_error"
            
        df = df.dropna(subset=['timestamp'])
        if df.empty:
            logger.info(f"[{site_code}@{task_pid}] BalanceHydro: DataFrame empty after timestamp processing (15-min Data). Skipping.")
            return [], "empty_after_timestamp_processing"

        def _normalise_header(h):
            h = re.sub(r'\s+', ' ', h).strip().lower()
            h = re.sub(r'\s*\(.*', '', h)
            return h
            
        # Mapping from normalized web header names to desired MySQL column names
        # Make sure these match the MMW variable codes or whatever you want your MySQL columns to be
        wanted_conversions = {
            'stage':                {'db_column': 'Meter_Hydros21_Depth', 'factor': 304.8}, # Convert feet to mm
            'stage1':                {'db_column': 'Meter_Hydros21_Depth', 'factor': 304.8}, # Convert feet to mm
            'specific conductance': {'db_column': 'Meter_Hydros21_Cond', 'factor': 1.0},
            'water temp':           {'db_column': 'Meter_Hydros21_Temp', 'factor': 1.0},
        }
        
        processed_data = {}
        for web_header_norm, spec in wanted_conversions.items():
            actual_df_col_name = None
            for df_col in df.columns:
                if _normalise_header(df_col) == web_header_norm:
                    actual_df_col_name = df_col
                    break
            
            if actual_df_col_name and actual_df_col_name in df.columns:
                vals = pd.to_numeric(df[actual_df_col_name], errors='coerce') * spec['factor']
                processed_data[spec['db_column']] = vals # Store using the desired MySQL column name
            else:
                logger.warning(f"[{site_code}@{task_pid}] BalanceHydro: Column containing '{web_header_norm}' not found in scraped data. Skipping.")
        
        processed_df = pd.DataFrame(processed_data, index=df.index)
        processed_df['timestamp'] = df['timestamp']
        
        processed_df = processed_df.sort_values('timestamp').reset_index(drop=True)

        logger.info(f"[{site_code}@{task_pid}] BalanceHydro: Successfully processed {len(processed_df)} rows after conversions and renaming (15-min Data).")
        logger.info(f"[{site_code}@{task_pid}] BalanceHydro: Final processed_df columns (15-min): {processed_df.columns.tolist()}")
        # logger.debug(f"[{site_code}@{task_pid}] BalanceHydro: Final processed_df head (15-min):\n{processed_df.head().to_string()}")
            
        return [processed_df], "success"

    except Exception as e:
        logger.error(f"[{site_code}@{task_pid}] BalanceHydro: An error occurred during scraping or processing: {e}", exc_info=True)
        return [], f"scrape_error: {str(e)}"
    finally:
        if driver:
            try:
                driver.quit()
            except Exception as e_quit:
                logger.warning(f"[{site_code}@{task_pid}] Error quitting Chrome driver: {e_quit}")

# --- Core Data Fetching Task (Single-Shot) ---
def update_creek_data_for_site_task(site_code: str, site_timezone: str, data_source: str, data_url: Optional[str]) -> Tuple[str, str, int]:
    task_pid = os.getpid()
    logger.info(f"[{site_code}@{task_pid}] Starting data fetch for source: {data_source} (Configured TZ: {site_timezone})")
    
    # We no longer need to setup Django in worker for writing, as we're not using ORM for writes
    # But for fetching SensorDetails configs in get_sensor_configurations_from_db(),
    # Django must be set up once in the main process.

    session = create_secure_session()

    all_data_frames: List[pd.DataFrame] = []
    status_msg: str = "failed"
    rows_processed_total = 0

    if data_source == "monitor_my_watershed":
        all_data_frames, status_msg = fetch_data_monitor_my_watershed(site_code, site_timezone, session)
    elif data_source == "purpleair":
        if not data_url:
            logger.error(f"[{site_code}@{task_pid}] PurpleAir: Missing external_sensor_url in config for PurpleAir source.")
            return site_code, "config_error_missing_url", 0
        
        sensor_id = extract_purpleair_id(data_url)
        if not sensor_id:
            logger.error(f"[{site_code}@{task_pid}] PurpleAir: Could not extract sensor ID from URL: {data_url}")
            return site_code, "invalid_purpleair_url", 0
        
        all_data_frames, status_msg = fetch_data_purpleair(sensor_id, site_code, session)
    elif data_source == "balance_hydro":
        if not SELENIUM_AVAILABLE:
            logger.error(f"[{site_code}@{task_pid}] Balance: Selenium is required but not available. Cannot fetch data.")
            return site_code, "selenium_unavailable", 0
        if not data_url:
            logger.error(f"[{site_code}@{task_pid}] Balance: Missing external_sensor_url in config for Balance source.")
            return site_code, "config_error_missing_url", 0

        all_data_frames, status_msg = fetch_data_balance_hydro(site_code, site_timezone, data_url)
    else:
        logger.error(f"[{site_code}@{task_pid}] Unknown data_source '{data_source}' for site {site_code}. Skipping fetch.")
        return site_code, "unknown_data_source", 0

    if not all_data_frames:
        logger.info(f"[{site_code}@{task_pid}] No data collected from {data_source}. Status: {status_msg}")
        return site_code, status_msg, 0

    # Merge all collected DataFrames into a single one
    merged_df: pd.DataFrame = all_data_frames[0]
    for df_to_merge in all_data_frames[1:]:
        if 'timestamp' not in df_to_merge.columns:
            logger.warning(f"[{site_code}@{task_pid}] DataFrame to merge does not have 'timestamp' column. Skipping merge for this DataFrame.")
            continue
        merged_df = pd.merge(merged_df, df_to_merge, on="timestamp", how="outer")
    
    if 'timestamp' in merged_df.columns:
        merged_df = merged_df.sort_values("timestamp").reset_index(drop=True)
    else:
        logger.error(f"[{site_code}@{task_pid}] 'timestamp' column not found in merged_df after initial processing. Cannot save data correctly.")
        return site_code, "missing_timestamp_column", 0
    
    if merged_df.empty:
        logger.info(f"[{site_code}@{task_pid}] Merged data is empty after final processing. Task complete.")
        return site_code, "no_data_merged", 0
    else:
        logger.info(f"[{site_code}@{task_pid}] Merged DataFrame final state: {len(merged_df)} rows and columns: {merged_df.columns.tolist()}")
        # logger.debug(f"[{site_code}@{task_pid}] Merged DataFrame head:\n{merged_df.head().to_string()}")

    # --- Save Data to MySQL via direct mysql.connector ---
    MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
    MYSQL_USER = os.getenv("MYSQL_USER", "scmg")
    MYSQL_PASSWORD = os.getenv("MYSQL_DATABASE_PASSWORD") # It's better to NOT default sensitive info
    MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "scmg")

    conn_mysql = None
    try:
        if not MYSQL_PASSWORD:
            logger.error(f"[{site_code}@{task_pid}] MySQL password not set in .env or environment variables. Cannot connect to database.")
            return site_code, "mysql_config_error", 0

        logger.info(f"[{site_code}@{task_pid}] Attempting to connect to MySQL DB: {MYSQL_DATABASE}@{MYSQL_HOST}")

        conn_mysql = mysql.connector.connect(
            host=MYSQL_HOST,
            user=MYSQL_USER,
            password=MYSQL_PASSWORD,
            database=MYSQL_DATABASE,
            connection_timeout=DATABASE_TIMEOUT_SECONDS
        )

        if not conn_mysql.is_connected():
            raise MySQLError("Failed to establish MySQL connection.")

        logger.debug(f"[{site_code}@{task_pid}] MySQL DB connection opened.")

        table_name_raw = site_code.lower()
        # Sanitize table name: keep only alphanumeric and underscores, replace others with underscore
        table_name = "".join(c if c.isalnum() or c == '_' else '_' for c in table_name_raw)
        # Ensure it starts with a letter or underscore and isn't a reserved MySQL name
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', table_name) or table_name.lower().startswith("mysql."):
            logger.error(f"[{site_code}@{task_pid}] Invalid sanitized table name: '{table_name}'. Cannot save data.")
            raise ValueError(f"Invalid table name {table_name}")

        actual_data_columns = [col for col in merged_df.columns if col != 'timestamp']
        logger.debug(f"[{site_code}@{task_pid}] actual_data_columns for MySQL: {actual_data_columns}")

        if not actual_data_columns:
            logger.warning(f"[{site_code}@{task_pid}] Merged DataFrame has no data columns other than 'timestamp' for MySQL write. Skipping.")
            return site_code, "merged_df_no_data_columns", 0

        logger.info(f"[{site_code}@{task_pid}] Columns detected for MySQL write: {actual_data_columns}")

        cursor = conn_mysql.cursor()

        # Dynamically create column definitions for the MySQL table
        db_column_definitions_parts = []
        for col in actual_data_columns:
            # Use appropriate MySQL data types (DOUBLE for numbers, TEXT for strings)
            if pd.api.types.is_numeric_dtype(merged_df[col]):
                db_column_definitions_parts.append(f'`{col}` DOUBLE')
            else:
                db_column_definitions_parts.append(f'`{col}` TEXT')

        db_column_definitions = ", ".join(db_column_definitions_parts)

        # MySQL-specific CREATE TABLE IF NOT EXISTS
        create_table_sql = f'''
            CREATE TABLE IF NOT EXISTS `{table_name}` (
                uuid VARCHAR(36) PRIMARY KEY,
                site_code VARCHAR(255),
                timestamp DATETIME UNIQUE,
                {db_column_definitions}
            )
        '''
        logger.debug(f"[{site_code}@{task_pid}] CREATE TABLE SQL for '{table_name}':\n{create_table_sql}")
        cursor.execute(create_table_sql)
        logger.info(f"[{site_code}@{task_pid}] Table '{table_name}' ensured to exist or created in MySQL.")

        # Add new columns to the table if they don't exist
        cursor.execute(f"SHOW COLUMNS FROM `{table_name}`;")
        existing_cols_info = cursor.fetchall()
        existing_col_names = {col_info[0] for col_info in existing_cols_info}

        for col in actual_data_columns:
            if col not in existing_col_names:
                if pd.api.types.is_numeric_dtype(merged_df[col]):
                    col_type = 'DOUBLE'
                else:
                    col_type = 'TEXT'
                try:
                    alter_table_sql = f"ALTER TABLE `{table_name}` ADD COLUMN `{col}` {col_type}"
                    logger.info(f"[{site_code}@{task_pid}] Executing ALTER TABLE: {alter_table_sql}")
                    cursor.execute(alter_table_sql)
                    logger.info(f"[{site_code}@{task_pid}] Added new column '{col}' with type {col_type} to table '{table_name}' in MySQL.")
                except MySQLError as e_alter:
                    logger.warning(f"[{site_code}@{task_pid}] Could not add column '{col}' to table '{table_name}' (might exist or other issue): {e_alter}")

        db_columns_for_insert_list = [f'`{vc}`' for vc in actual_data_columns]
        db_columns_for_insert = ", ".join(db_columns_for_insert_list)
        db_value_placeholders = ", ".join(["%s"] * len(actual_data_columns)) # MySQL uses %s for placeholders

        # MySQL ON DUPLICATE KEY UPDATE syntax for upsert
        db_update_parts_list = [f'`{vc}` = VALUES(`{vc}`)' for vc in actual_data_columns]
        db_update_parts = ",\n            ".join(db_update_parts_list)

        upsert_template_sql = f'''
            INSERT INTO `{table_name}` (uuid, site_code, timestamp, {db_columns_for_insert})
            VALUES (%s, %s, %s, {db_value_placeholders})
            ON DUPLICATE KEY UPDATE
                {db_update_parts},
                site_code = VALUES(site_code),
                uuid = VALUES(uuid)
        '''
        logger.debug(f"[{site_code}@{task_pid}] Upsert SQL template for MySQL:\n{upsert_template_sql}")
        logger.info(f"[{site_code}@{task_pid}] Starting data upsert into MySQL table '{table_name}'.")

        insert_data = []
        for idx, row_data_point in merged_df.iterrows():
            ts_obj_aware = row_data_point['timestamp']
            
            if pd.isna(ts_obj_aware):
                logger.warning(f"[{site_code}@{task_pid}] Row {idx}: Invalid timestamp found, skipping: {row_data_point.to_dict()}")
                continue

            # Convert Pandas Timestamp to naive Python datetime for MySQL DATETIME column
            # MySQL DATETIME columns typically do not store timezone info.
            ts_obj_naive = ts_obj_aware.to_pydatetime().replace(tzinfo=None)

            param_values = [str(uuid.uuid4()), site_code, ts_obj_naive]
            for vc_col in actual_data_columns:
                value = row_data_point.get(vc_col)
                if pd.isna(value):
                    param_values.append(None)
                else:
                    if isinstance(value, np.generic):
                         param_values.append(value.item())
                    else:
                         param_values.append(value)

            insert_data.append(tuple(param_values))

        if insert_data:
            cursor.executemany(upsert_template_sql, insert_data)
            conn_mysql.commit()
            rows_processed_total = cursor.rowcount # For executemany, this is the sum of rows affected
            logger.info(f"[{site_code}@{task_pid}] Data upserted into MySQL table '{table_name}'. {rows_processed_total} rows processed.")
            status_msg = "success"
        else:
            logger.info(f"[{site_code}@{task_pid}] No valid rows to insert into MySQL table '{table_name}'.")
            status_msg = "no_valid_rows_for_insert"


    except MySQLError as db_e:
        logger.error(f"[{site_code}@{task_pid}] MySQL DB operation error: {db_e}", exc_info=True)
        if conn_mysql and conn_mysql.is_connected(): conn_mysql.rollback()
        status_msg = f"mysql_db_error: {str(db_e)}"
    except ValueError as val_e:
        logger.error(f"[{site_code}@{task_pid}] Value error during MySQL DB operation: {val_e}", exc_info=True)
        status_msg = f"value_error: {str(val_e)}"
    except Exception as e_final:
        logger.error(f"[{site_code}@{task_pid}] Unexpected error during final processing/MySQL DB write: {e_final}", exc_info=True)
        status_msg = f"final_processing_error: {str(e_final)}"
    finally:
        if conn_mysql and conn_mysql.is_connected():
            try:
                conn_mysql.close()
                logger.debug(f"[{site_code}@{task_pid}] Closed MySQL DB connection.")
            except Exception as e_close:
                logger.warning(f"[{site_code}@{task_pid}] Exception while trying to close MySQL connection: {e_close}")

    logger.info(f"[Task Worker {task_pid}] Completed data update for site: {site_code} with final status: {status_msg}")
    return site_code, status_msg, rows_processed_total

# --- Callbacks for Async Pool Tasks ---
def task_callback_handler(result: Union[Tuple[str, str, int], BaseException], context: str, site_code_ctx: str):
    global SITE_FETCH_TRACKER
    
    site_code_event: str = ""
    status_event: str = ""
    rows_processed_event: int = 0
    is_error: bool = False
    exc_info_data: Optional[BaseException] = None

    if context == "completed" and isinstance(result, tuple) and len(result) == 3:
        site_code_event, status_event, rows_processed_event = result
        log_message = f"Async task for site '{site_code_event}' completed. Status: {status_event}."
        if status_event == "success":
            log_message += f" Rows processed: {rows_processed_event}."
        logger.info(log_message)
    elif context == "error" and isinstance(result, BaseException):
        site_code_event = site_code_ctx
        status_event = f"error_exception: {type(result).__name__}({str(result)})"
        is_error = True
        exc_info_data = result
        logger.error(f"Async task for site '{site_code_event}' failed: {status_event}", exc_info=exc_info_data)
    else:
        site_code_event = site_code_ctx
        status_event = "unknown_callback_error"
        is_error = True
        logger.error(f"Unexpected callback. Context: '{context}', Site Ctx: '{site_code_event}', Result Type: {type(result)}, Result: {result}")

    if site_code_event in SITE_FETCH_TRACKER:
        tracker_entry = SITE_FETCH_TRACKER[site_code_event]
        if not is_error and status_event == "success":
            tracker_entry['status'] = 'idle'
        # Expanded list of "soft" failures that don't trigger an immediate retry penalty
        elif status_event in ["no_data_collected", "no_data_merged", "merged_df_no_data_columns", "selenium_unavailable",
                              "table_not_found", "no_data", "no_data_extracted", "timestamp_parsing_error",
                              "empty_after_timestamp_processing", "missing_timestamp_column", "timeout_or_15min_table_not_found",
                              "bs4_table_not_found", "no_headers_found", "no_headers_or_data_rows_found",
                              "no_15min_data_extracted_bs4", "dataframe_creation_failed_bs4",
                              "config_error_missing_display_name", "invalid_purpleair_url", "config_error_missing_url",
                              "mysql_config_error", "site_not_found_in_config_db", "no_valid_rows_for_insert"]:
            tracker_entry['status'] = 'idle'
            logger.info(f"Site {site_code_event} completed with status '{status_event}', will run again as per normal schedule.")
        else:
            tracker_entry['status'] = 'error_retry_scheduled'
            
        tracker_entry['last_run_end_time'] = dt_class.now(dt_timezone.utc)
        tracker_entry['current_async_result'] = None
        
        if tracker_entry['status'] == 'error_retry_scheduled':
            error_penalty_minutes = 5
            current_freq = tracker_entry.get('freq_minutes', MAIN_LOOP_SLEEP_SECONDS // 60)
            retry_delay_minutes = max(1, current_freq) + error_penalty_minutes
            
            tracker_entry['next_run_time'] = dt_class.now(dt_timezone.utc) + timedelta(minutes=retry_delay_minutes)
            logger.info(f"Site {site_code_event} errored (status: {status_event}). Rescheduled with penalty to: {tracker_entry['next_run_time'].strftime('%Y-%m-%d %H:%M:%S %Z')}")
    else:
        logger.warning(f"Site {site_code_event} from task callback (context: {context}, status: {status_event}) not found in SITE_FETCH_TRACKER.")

# --- Function to get sensor configurations ---
def get_sensor_configurations_from_db() -> List[Dict[str, Any]]:
    configs: List[Dict[str, Any]] = []
    try:
        sensor_details_qs = SensorDetails.objects.all().values('site_code', 'freq', 'timezone', 'data_source', 'source_url')
        
        for row_data in sensor_details_qs:
            try:
                freq_val = int(row_data['freq'])
                site_code_val = str(row_data['site_code']).strip()
                timezone_val = str(row_data['timezone']).strip() if row_data['timezone'] else 'UTC'
                data_source_val = str(row_data['data_source']).strip().lower()
                external_sensor_url_val = str(row_data['source_url']).strip() if row_data['source_url'] else None

                # --- FIX FOR MMW SITE CODE CAPITALIZATION ---
                if data_source_val == 'monitor_my_watershed':
                    # Apply capitalization based on the specific site's known working case
                    # Assuming 'scnf010' needs to be 'SCNF010'
                    if site_code_val.lower() == 'scnf010': # Apply specific fix for scnf010
                        site_code_val = 'SCNF010' # Enforce correct capitalization for API calls
                    # Add similar 'if' statements for other MMW sites if they have specific capitalization needs
                    # For example:
                    # elif site_code_val.lower() == 'north_fork_0':
                    #     site_code_val = 'North_Fork_0' # Or whatever the correct case is
                # --- END FIX ---

                if freq_val > 0 and site_code_val and data_source_val:
                    configs.append({
                        'site_code': site_code_val,
                        'freq': freq_val,
                        'timezone': timezone_val,
                        'data_source': data_source_val,
                        'data_url': external_sensor_url_val,
                    })
                else:
                    logger.warning(f"Skipping site configuration with invalid data: site_code='{site_code_val}', freq='{row_data['freq']}', tz='{row_data['timezone']}', source='{row_data['data_source']}'")
            except (ValueError, TypeError) as e:
                logger.warning(f"Error processing sensor config row {dict(row_data) if row_data else 'N/A'}: {e}")
        logger.info(f"Fetched {len(configs)} valid sensor configurations from config DB.")
        return configs
    except Exception as e:
        logger.error(f"Error fetching sensor configurations from Django DB: {e}", exc_info=True)
        return []

# --- Main Application Logic ---
def main_manager():

    #watch dog logic
    n = sdnotify.SystemdNotifier()
    
    global WEB_SCRAPE_POOL, API_POOL, SITE_FETCH_TRACKER
    script_start_time = dt_class.now(dt_timezone.utc)
    
    try:
        ctx = multiprocessing.get_context("spawn")
        WEB_SCRAPE_POOL = ctx.Pool(processes=WEB_SCRAPE_POOL_SIZE, maxtasksperchild=MAX_TASKS_PER_CHILD)
        API_POOL = ctx.Pool(processes=API_POOL_SIZE, maxtasksperchild=MAX_TASKS_PER_CHILD)

        def close_pools():
            global WEB_SCRAPE_POOL, API_POOL
            if WEB_SCRAPE_POOL:
                logger.info("Closing web scrape pool...")
                WEB_SCRAPE_POOL.close()
                WEB_SCRAPE_POOL.join()
                logger.info("Web scrape pool closed.")
            if API_POOL:
                logger.info("Closing API pool...")
                API_POOL.close()
                API_POOL.join()
                logger.info("API pool closed.")
        atexit.register(close_pools)

        logger.info(f"Initialized web scraping pool: {WEB_SCRAPE_POOL_SIZE} workers.")
        logger.info(f"Initialized API pool: {API_POOL_SIZE} workers.")
    except Exception as e:
        logger.critical(f"Failed to initialize multiprocessing pools: {e}", exc_info=True)
        sys.exit(1)
        
    #watch dog logic    
    n.notify("READY=1")

    iteration = 0
    while True:
        run_duration_sec = (dt_class.now(dt_timezone.utc) - script_start_time).total_seconds()
        if SCHEDULED_RESTART_HOURS > 0 and run_duration_sec > (SCHEDULED_RESTART_HOURS * 3600):
            logger.info(f"Scheduled restart after approx {SCHEDULED_RESTART_HOURS} hrs. Exiting.")
            break

        n.notify("WATCHDOG=1")
        
        logger.info(f"Main manager loop iteration {iteration + 1} starting...")
        now_utc = dt_class.now(dt_timezone.utc)

        #watchdog logic

        
        try:
            current_configs_from_db = get_sensor_configurations_from_db()
            
            configured_site_codes_only = {config['site_code'] for config in current_configs_from_db}

            for site_code_tracked in list(SITE_FETCH_TRACKER.keys()):
                if site_code_tracked not in configured_site_codes_only:
                    logger.info(f"Site {site_code_tracked} removed from config, removing from tracker.")
                    if SITE_FETCH_TRACKER[site_code_tracked].get('current_async_result'):
                        logger.warning(f"Task for removed site {site_code_tracked} might still be running. Not attempting explicit termination.")
                    del SITE_FETCH_TRACKER[site_code_tracked]
            
            for config_item in current_configs_from_db:
                site_code = config_item['site_code']
                freq_minutes = config_item['freq']
                site_timezone = config_item['timezone']
                data_source = config_item['data_source']
                data_url = config_item['data_url']

                if site_code not in SITE_FETCH_TRACKER:
                    SITE_FETCH_TRACKER[site_code] = {
                        'last_run_start_time': None, 'last_run_end_time': None,
                        'next_run_time': now_utc,
                        'freq_minutes': freq_minutes,
                        'site_timezone': site_timezone,
                        'data_source': data_source,
                        'data_url': data_url,
                        'current_async_result': None, 'status': 'idle'
                    }
                    logger.info(f"Tracking new site {site_code} (source: {data_source}, freq: {freq_minutes}m, tz: {site_timezone}). Scheduled for immediate run.")
                
                elif (SITE_FETCH_TRACKER[site_code]['freq_minutes'] != freq_minutes or
                      SITE_FETCH_TRACKER[site_code]['site_timezone'] != site_timezone or
                      SITE_FETCH_TRACKER[site_code]['data_source'] != data_source or
                      SITE_FETCH_TRACKER[site_code]['data_url'] != data_url):
                    
                    old_freq = SITE_FETCH_TRACKER[site_code]['freq_minutes']
                    old_tz = SITE_FETCH_TRACKER[site_code]['site_timezone']
                    old_source = SITE_FETCH_TRACKER[site_code]['data_source']
                    old_url = SITE_FETCH_TRACKER[site_code]['data_url']
                    
                    SITE_FETCH_TRACKER[site_code]['freq_minutes'] = freq_minutes
                    SITE_FETCH_TRACKER[site_code]['site_timezone'] = site_timezone
                    SITE_FETCH_TRACKER[site_code]['data_source'] = data_source
                    SITE_FETCH_TRACKER[site_code]['data_url'] = data_url
                    
                    logger.info(f"Site {site_code} configuration updated: Freq {old_freq}m -> {freq_minutes}m, TZ {old_tz} -> {site_timezone}, Source {old_source} -> {data_source}, URL {old_url} -> {data_url}.")
                    
                    last_event_time = SITE_FETCH_TRACKER[site_code].get('last_run_end_time') or SITE_FETCH_TRACKER[site_code].get('last_run_start_time')
                    if last_event_time and SITE_FETCH_TRACKER[site_code]['status'] != 'error_retry_scheduled':
                        SITE_FETCH_TRACKER[site_code]['next_run_time'] = now_utc + timedelta(minutes=freq_minutes)
                        logger.debug(f"Site {site_code} next run time adjusted due to freq/tz/source/url change: {SITE_FETCH_TRACKER[site_code]['next_run_time']}")

            for site_code, tracker_info in SITE_FETCH_TRACKER.items():
                async_res = tracker_info.get('current_async_result')
                if async_res and not async_res.ready():
                    logger.debug(f"Task for site {site_code} is still running. Skipping new dispatch.")
                    continue
                
                if async_res and async_res.ready():
                    logger.debug(f"Async result for {site_code} is ready (callback should have updated state).")
                    tracker_info['current_async_result'] = None
                    if tracker_info['status'] == 'running':
                        tracker_info['status'] = 'idle'

                if tracker_info['status'] != 'running' and now_utc >= tracker_info['next_run_time']:
                    current_site_timezone = tracker_info.get('site_timezone', 'UTC')
                    current_data_source = tracker_info.get('data_source', 'monitor_my_watershed')
                    current_data_url = tracker_info.get('data_url')
                    
                    logger.info(f"Dispatching task for site: {site_code} (Source: {current_data_source}, TZ: {current_site_timezone}). Next scheduled: {tracker_info['next_run_time'].strftime('%Y-%m-%d %H:%M:%S %Z')}")
                    tracker_info['status'] = 'running'
                    tracker_info['last_run_start_time'] = now_utc
                    tracker_info['last_run_end_time'] = None
                    
                    success_cb = partial(task_callback_handler, context="completed", site_code_ctx=site_code)
                    error_cb = partial(task_callback_handler, context="error", site_code_ctx=site_code)
                    
                    if current_data_source == 'balance_hydro':
                        target_pool = WEB_SCRAPE_POOL
                        pool_name = "WEB_SCRAPE_POOL"
                    elif current_data_source in ['monitor_my_watershed', 'purpleair']:
                        target_pool = API_POOL
                        pool_name = "API_POOL"
                    else:
                        logger.error(f"Unknown data source '{current_data_source}' for site {site_code}. Cannot dispatch to a pool.")
                        tracker_info['status'] = 'error_unhandled_source'
                        tracker_info['next_run_time'] = now_utc + timedelta(minutes=60)
                        continue

                    if target_pool is None:
                        logger.critical(f"Target pool ({pool_name}) is None. Cannot dispatch task for site {site_code}.")
                        tracker_info['status'] = 'error_pool_none'
                        tracker_info['next_run_time'] = now_utc + timedelta(minutes=60)
                        continue

                    logger.debug(f"Dispatching site {site_code} to {pool_name}.")
                    new_async_res = target_pool.apply_async(
                        update_creek_data_for_site_task,
                        args=(site_code, current_site_timezone, current_data_source, current_data_url,),
                        callback=success_cb,
                        error_callback=error_cb
                    )
                    tracker_info['current_async_result'] = new_async_res
                    tracker_info['next_run_time'] = now_utc + timedelta(minutes=tracker_info['freq_minutes'])
                elif tracker_info['status'] == 'idle':
                    logger.debug(f"Site {site_code} not due. Next: {tracker_info['next_run_time'].strftime('%Y-%m-%d %H:%M:%S %Z')}")

        except Exception as e_main:
            logger.critical(f"Main manager loop: Critical error: {e_main}", exc_info=True)
            time.sleep(MAIN_LOOP_SLEEP_SECONDS)

        iteration += 1
        logger.debug(f"Main manager loop iteration {iteration} end. Sleeping for {MAIN_LOOP_SLEEP_SECONDS}s.")
        time.sleep(MAIN_LOOP_SLEEP_SECONDS)
        
    logger.info("Main manager loop terminated (scheduled restart or manual stop).")

# --- Graceful Shutdown ---
def handle_shutdown_signal(signum, frame):
    logger.info(f"Shutdown initiated by signal {signal.Signals(signum).name}. Exiting gracefully.")
    sys.exit(0)

signal.signal(signal.SIGINT, handle_shutdown_signal)
signal.signal(signal.SIGTERM, handle_shutdown_signal)

if __name__ == '__main__':
    try:
        main_manager()
        logger.info("Main manager loop completed, exiting cleanly (status 0).")
        sys.exit(0)
    except SystemExit as se:
        if se.code != 0:
            logger.warning(f"Script exited with SystemExit code: {se.code} (non-zero).")
            sys.exit(se.code)
        else:
            logger.info("Script exited cleanly (SystemExit 0).")
    except Exception as e_global:
        logger.critical(f"Critical unhandled exception in __main__: {e_global}", exc_info=True)
        sys.exit(1)

