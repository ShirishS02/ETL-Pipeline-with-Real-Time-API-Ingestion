#  ETL Pipeline with Real-Time API Ingestion

An end-to-end ETL (Extract, Transform, Load) pipeline built with **Apache Airflow** on **Astronomer**, designed to ingest real-time data from external APIs and process it using automated, scheduled workflows.

---

##  Project Overview

This project demonstrates a production-style ETL pipeline that:
- **Extracts** real-time data from a public REST API (Open Notify API)
- **Transforms** the data using Python-based Airflow tasks
- **Loads** and displays the processed results using dynamic task mapping

The pipeline tracks astronauts currently in space and processes each record dynamically using Apache Airflow's **TaskFlow API**.

---

##  Tech Stack

| Tool | Purpose |
|---|---|
| **Apache Airflow** | Workflow orchestration and task scheduling |
| **Astronomer CLI** | Local Airflow development and deployment |
| **Python** | ETL logic and DAG definitions |
| **Docker** | Containerized Airflow environment |
| **Open Notify API** | Real-time data source (astronauts in space) |
| **PostgreSQL** | Airflow metadata database |

---

##  Project Structure

```
ETL-Pipeline-with-Real-Time-API-Ingestion/
│
├── dags/                  # Airflow DAG definitions (Python files)
├── tests/dags/            # DAG integrity tests
├── .astro/                # Astronomer configuration files
├── Dockerfile             # Astro Runtime Docker image
├── requirements.txt       # Python dependencies
├── packages.txt           # OS-level dependencies
├── .dockerignore          # Docker ignore rules
└── .gitignore             # Git ignore rules
```

---

##  How It Works

```
[Open Notify API] 
        ↓
  Extract: Fetch list of astronauts currently in space
        ↓
  Transform: Process each astronaut record dynamically
        ↓
  Load: Output results for each astronaut (dynamic task mapping)
```

The DAG uses **dynamic task mapping** to automatically scale tasks based on the number of astronauts returned by the API — no hardcoding required!

---

##  Getting Started

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop) installed and running
- [Astronomer CLI](https://www.astronomer.io/docs/astro/cli/install-cli) installed

### Installation

```bash
# 1. Clone the repository
git clone https://github.com/ShirishS02/ETL-Pipeline-with-Real-Time-API-Ingestion.git

# 2. Navigate to the project folder
cd ETL-Pipeline-with-Real-Time-API-Ingestion

# 3. Start Airflow locally
astro dev start
```

### Access the Airflow UI

Once all containers are running, open your browser and go to:

```
http://localhost:8080
```

> Default credentials: **Username:** `admin` | **Password:** `admin`

---

##  Docker Services

When you run `astro dev start`, the following containers spin up:

| Container | Role |
|---|---|
| **Postgres** | Airflow metadata database |
| **Scheduler** | Monitors and triggers tasks |
| **DAG Processor** | Parses DAG files |
| **API Server** | Serves the Airflow UI and API |
| **Triggerer** | Handles deferred tasks |

---

##  DAG Details

| Property | Value |
|---|---|
| **DAG Name** | `etl_astronauts_pipeline` |
| **Data Source** | Open Notify API |
| **Schedule** | Configurable (daily/hourly) |
| **Task Pattern** | TaskFlow API with dynamic task mapping |
| **Language** | Python |

---

##  API Used

**Open Notify API** — `http://api.open-notify.org/astros.json`

Returns real-time data about astronauts currently aboard the International Space Station (ISS) and other spacecraft.

Sample Response:
```json
{
  "people": [
    {"name": "Astronaut Name", "craft": "ISS"},
    ...
  ],
  "number": 7,
  "message": "success"
}
```

---

##  Key Concepts Demonstrated

- ✅ Real-time API data ingestion
- ✅ Apache Airflow DAG creation using **TaskFlow API**
- ✅ **Dynamic task mapping** for scalable pipelines
- ✅ Containerized workflow using **Docker**
- ✅ Local development with **Astronomer CLI**
- ✅ Automated scheduling and monitoring via Airflow UI

---

##  Author

**Shirish S.**
- GitHub: [@ShirishS02](https://github.com/ShirishS02)

---

##  License

This project is open source and available under the [MIT License](LICENSE).