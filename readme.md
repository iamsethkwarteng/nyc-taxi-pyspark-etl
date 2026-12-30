# NYC Taxi ETL Pipeline with PySpark and Delta Lake

An ETL pipeline that processes nearly 3 million New York City yellow taxi trips from January 2024. It checks the raw data for missing values, removes invalid trips, adds a pickup date and saves the result as a Delta table.

## Pipeline

| Step | What it does |
|---|---|
| **Extract** | Reads the raw trip data from a Parquet file |
| **Validate** | Counts missing values in every column, before and after cleaning |
| **Clean** | Removes invalid, incomplete and out-of-range trips |
| **Transform** | Adds a `pickup_date` column from the pickup timestamp |
| **Load** | Writes the cleaned data to a Delta table |

### Cleaning rules

A trip is kept only if:

- the fare, total amount and trip distance are greater than 0
- the passenger count is recorded and greater than 0
- the pickup falls in January 2024

## Results

| | Rows | Share of raw |
|---|---|---|
| Raw trips | 2,964,624 | 100% |
| Removed: missing passenger count | 140,162 | 4.7% |
| Removed: other rules only | 100,674 | 3.4% |
| **Kept** | **2,723,788** | **91.9%** |

More than half of the removed trips were dropped because the passenger count was missing, so totals based on the cleaned data are lower than the raw totals.

## Tech stack

- Python 3.13
- PySpark 4.3.0
- Delta Lake 4.5.0
- Java 21

## Project structure

```
.
├── data/                  # Not included in the repository
│   ├── yellow_tripdata_2024-01.parquet
│   └── taxi_zone_lookup.csv
├── part1_etl/
│   └── main.py
└── README.md
```

## How to run

1. Install Java, then the Python packages:

   ```bash
   pip install pyspark==4.3.0 delta-spark==4.5.0
   ```

2. Download the January 2024 yellow taxi file from the [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) page and put it in `data/`.

3. Set up Hadoop for your system:
   - **Windows:** put `winutils.exe` and `hadoop.dll` in `C:\hadoop\bin`.
   - **macOS / Linux:** remove the `HADOOP_HOME` and `PATH` lines at the top of `main.py`.

4. Run the pipeline:

   ```bash
   python part1_etl/main.py
   ```

The first run needs an internet connection to download the Delta Lake JARs. The cleaned table is saved to `data/cleaned_taxi_data`.

## Data source

Trip data is published by the [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## Author

Seth Asante Kwarteng