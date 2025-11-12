**USA Gas Prices ETL Pipeline with Apache Airflow**

### **Description**
An automated ETL (Extract, Transform, Load) pipeline built with Apache Airflow that fetches real-time gas prices for Washington state, processes the data, and loads it into a PostgreSQL database. The entire system is containerized using Docker for easy deployment and scalability.

---

### **README.md**

```markdown
# USA Gas Prices ETL Pipeline with Apache Airflow

This project implements an automated ETL (Extract, Transform, Load) pipeline using Apache Airflow. It periodically fetches gas price data for Washington state from a public API, cleans and transforms it, and stores it in a PostgreSQL database.

## Features

- **Automated Data Ingestion**: Fetches gas price data hourly from the CollectAPI.
- **Data Processing**: Cleans and prepares the data for analysis.
- **Database Integration**: Loads the processed data into a PostgreSQL table.
- **Containerized Workflow**: Fully dockerized using Docker Compose for easy setup and execution.
- **Orchestration**: Managed by Apache Airflow for scheduling, monitoring, and dependency management.

## Tech Stack

- **Apache Airflow** - Workflow orchestration
- **PostgreSQL** - Data storage
- **Docker & Docker Compose** - Containerization
- **Python 3** - Core programming language
- **Pandas** - Data manipulation
- **SQLAlchemy** - Database interaction
- **CollectAPI** - Data source for gas prices

## Project Structure

```
usa-gas-prices-etl/
├── dags/
│   └── usa_gas_price_etl.py   # Main Airflow DAG file
├── config/                    # Airflow configuration directory
├── plugins/                   # Custom Airflow plugins (if any)
├── logs/                      # Airflow logs (mounted volume)
├── .env.example               # Example environment variables file
├── docker-compose.yaml        # Docker Compose setup
└── README.md
```

## Setup Instructions

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)

### 1. Clone the Repository

```bash
git clone <your-repository-url>
cd usa-gas-prices-etl
```

### 2. Configure Environment Variables

1. Copy the example environment file:
   ```bash
   cp .env.example .env
   ```
2. Edit the `.env` file and fill in your credentials:
   ```bash
   # API Configuration
   API_KEY=your_collectapi_key_here
   API_URL=api.collectapi.com

   # Database Configuration
   POSTGRES_USER=postgres
   POSTGRES_PASSWORD=postgres
   POSTGRES_DB=postgres
   POSTGRES_HOST=postgres
   POSTGRES_PORT=5432

   # Airflow Configuration
   AIRFLOW_UID=50000
   AIRFLOW_IMAGE_NAME=apache/airflow:3.0.0
   ```

   **Important**: Get your free API key from [CollectAPI](https://collectapi.com/).

### 3. Initialize and Start the Services

Run the following command to build the images and start all services:

```bash
docker-compose up -d
```

This will start:
- PostgreSQL database
- Redis (as Celery broker)
- Airflow Webserver (on port 8085)
- Airflow Scheduler
- Airflow Worker
- Flower (Celery monitoring on port 5555)

### 4. Access Airflow Web Interface

1. Open your browser and go to `http://localhost:8085`
2. Login with the default credentials:
   - Username: `airflow`
   - Password: `airflow`

### 5. Enable and Monitor the DAG

1. In the Airflow UI, find the `usa_price_etl_dag` DAG.
2. Toggle the switch to activate it (it should be unpaused by default).
3. The DAG will run hourly as scheduled.

## How It Works

The ETL pipeline consists of three main tasks:

1. **fetch_data**: 
   - Makes an API call to CollectAPI to get current gas prices for Washington state
   - Pushes the raw data to XCom for sharing between tasks

2. **clean_data**:
   - Retrieves raw data from XCom
   - Cleans and transforms the data (removes unnecessary rows, renames columns)
   - Pushes cleaned data back to XCom

3. **load_to_postgres**:
   - Retrieves cleaned data from XCom
   - Establishes connection to PostgreSQL
   - Loads the data into the `usa_state_prices_new` table

## Database Schema

The data is stored in a table called `usa_state_prices_new` with the following structure:
- `city`: City name
- `gasoline`: Gasoline price
- `diesel`: Diesel price
- Other columns as provided by the API

## Troubleshooting

- **DAG not visible**: Ensure all containers are running healthy with `docker-compose ps`.
- **API connection errors**: Verify your API key in the `.env` file.
- **Database connection issues**: Check if PostgreSQL container is running and credentials are correct.
- **View logs**: Use `docker-compose logs -f airflow-scheduler` to debug scheduler issues.

## License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.
```