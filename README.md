Night Heron: Environmental Monitoring & Alerting System

Night Heron is a full-stack, real-time environmental monitoring and alerting system designed to ingest sensor data from field devices, apply threshold- and ML-based alert logic, and trigger email/SMS notifications. It is built using Django, MySQL, and a modular Python daemon architecture.

Supports integration with:
- Monitor My Watershed (Hydros21 sensors)
- Balance Hydrologics time series
- PurpleAir air quality sensors
- WeatherAPI for rain suppression logic

---

System Overview

<img width="551" height="264" alt="image" src="https://github.com/user-attachments/assets/f72a18dd-75b8-44b3-a43a-59fc5d7b9fca" />


Core Components

| Component | Description |
|---|---|
| `get_creek_data.py` | A standalone Python script that polls external sources (like Monitor My Watershed, PurpleAir, and Balance Hydrologics) for real-time creek sensor data and saves it to the database. |
| `email_alerts.py` | The main alerting daemon. This script continuously evaluates sensor data against user-defined rules (static, moving, or ML-based) and sends alerts via email and SMS. |
| Django Backend | A web application that provides a user interface for managing sensors, alert rules, users, and groups. It also serves a REST API for data access. |
| MySQL Database | The central database used for storing all sensor readings, application configurations, and alert event logs. |
| REST API | Provides endpoints for querying sensor data, which can be used by a frontend dashboard or other applications. |
| `systemd` Services | The `get_creek_data.py` and `email_alerts.py` scripts are designed to run as persistent background services using `systemd` on a server. |

---

`get_creek_data.py`: The Data Acquisition Engine

This script is the first part of the data pipeline, responsible for fetching raw data from various external sources and storing it in the MySQL database.

How It Works

- Multiprocessing for Efficiency: The script uses a multiprocessing pool to fetch data from different sites concurrently. This prevents a slow response from one data source from blocking the others.
- Modular Data Fetching Functions: Each data source has its own dedicated function:
    - `fetch_data_monitor_my_watershed`: Interacts with the Monitor My Watershed API to get sensor readings.
    - `fetch_data_purpleair`: Fetches data from the PurpleAir API using an API key.
    - `fetch_data_balance_hydro`: Uses Selenium to perform web scraping of the Balance Hydrologics website to get data from their tables.
- Dynamic Table and Column Management: For each site, the script dynamically creates a corresponding table in the MySQL database if it doesn't exist. It also adds new columns to the table if new sensor variables are detected.
- Data Insertion: The script connects directly to the MySQL database to insert the fetched data. It uses `mysql.connector` for this purpose.
- Continuous Operation: The script is designed to run in a continuous loop, with a configurable sleep interval between each data fetching cycle.

---

`email_alerts.py`: The Alerting Daemon

This is the core of the alert system. It runs as a separate, continuous process, constantly checking for new data and evaluating it against the rules defined in the Django application.

How It Works

- Rule-Based Evaluation: The script queries the Django database to load all active alert rules. It supports three types of rules:
    - Static Thresholds: Simple upper and lower bounds on sensor values.
    - Moving Thresholds: Dynamic thresholds based on a percentage deviation from a moving average of the sensor data.
    - Advanced ML-Powered Alerts: Uses machine learning models to predict expected sensor values and triggers an alert if the actual value deviates significantly from the prediction.
- Machine Learning Integration:
    - Model Training: For advanced alerts, the script can train machine learning models (e.g., RandomForest, GradientBoosting) using historical sensor and weather data. It uses `scikit-learn` for model creation and `optuna` for hyperparameter tuning.
    - Prediction: The trained models are used to predict sensor values. The script then compares the actual sensor reading to the predicted value to determine if an alert should be triggered.
- Rain Suppression Logic: To reduce false alarms, especially for water-related sensors, the script can be configured to temporarily pause alerts if rain has recently occurred or is forecasted. It uses the WeatherAPI to get precipitation data.
- Asynchronous Notifications: When an alert is triggered, the script uses a multiprocessing pool to send out email and SMS notifications without blocking the main alert evaluation loop.
- Alert Logging: Every alert event, including suppressed alerts, is logged to the `AlertEvent` table in the database for auditing and display in the web interface.

---

The Django Application: Management and Security

The Django project provides the user-facing part of the system, allowing for configuration and management of the data acquisition and alerting pipelines.

Key Components

- Models (`models.py`): Defines the database schema for the application's configuration. The key models are:
    - `SensorDetails`: Stores information about each sensor, including its data source, update frequency, and associated user group.
    - `StaticThreshold`, `MovingThreshold`, `AdvancedAlert`: These models store the parameters for the different types of alert rules. Each rule is linked to a `SensorDetails` entry.
    - `AlertEvent`: A log of all triggered and suppressed alerts.
- Views (`views.py`): Contains the business logic for the web pages. It includes views for listing, creating, updating, and deleting sensors and alert rules. The views also implement permission checks to ensure that users can only access resources belonging to their group.
- Forms (`forms.py`): Defines the forms used in the web interface for creating and editing sensors and alert rules. These forms handle data validation.
- URLs (`urls.py`): Maps URLs to the corresponding views, defining the web application's structure.
- Admin Interface (`admin.py`): The Django admin is configured to allow superusers to manage all data models directly.
- Database Routing (`routers.py`): A database router is used to direct all read and write operations for the creek data to a separate `creek_data` database, keeping it separate from the main Django application database.

Security

- User and Group Permissions: The system has a robust permission model. Users are organized into groups, and access to sensors and alert rules is restricted based on group membership. This ensures that different teams or organizations can use the system without accessing each other's data.
- Superuser Access: Superusers have unrestricted access to all data and configurations in the system.
- Environment Variables for Secrets: All sensitive information, such as API keys, database credentials, and email passwords, is loaded from a `.env` file and is not hardcoded in the source code.
- Content Security Policy (CSP): The web interface implements a Content Security Policy to mitigate cross-site scripting (XSS) and other injection attacks.

---

Directory Structure

NightHeron/
├── manage.py
├── .env
├── get_creek_data.py
├── email_alerts.py
├── requirements.txt
├── app/
│   ├── settings.py
│   ├── urls.py
│   └── wsgi.py
├── base/
│   ├── __init__.py
│   ├── admin.py
│   ├── apps.py
│   ├── forms.py
│   ├── models.py
│   ├── urls.py
│   └── views.py
├── static/
└── templates/

---

Setup Instructions

1. Clone & Install
git clone <your-repo-url>
cd NightHeron
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

2. Configure `.env`
Create a `.env` file in the root directory with the following:
SECRET_KEY=<your-django-secret-key>
MYSQL_DATABASE_NAME=<your-db-name>
MYSQL_DATABASE_USER=<your-db-user>
MYSQL_DATABASE_PASSWORD=<your-db-password>
MYSQL_HOST=localhost
EMAIL_HOST_USER=<your-smtp-user>
EMAIL_HOST_PASSWORD=<your-smtp-password>
TWILIO_SID=<your-twilio-sid>
TWILIO_TOKEN=<your-twilio-token>
WEATHER_API_KEY=<your-weather-api-key>
PURPLEAIR_API_KEY=<your-purpleair-api-key>

3. Migrate Database
python manage.py migrate

4. Create Superuser
python manage.py createsuperuser

5. Run Daemons
python get_creek_data.py
python email_alerts.py
For production, it is recommended to run these scripts as `systemd` services.

6. Start Web Server
python manage.py runserver
