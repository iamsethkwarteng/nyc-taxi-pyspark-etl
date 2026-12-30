# NYC Taxi ETL and Analytics with PySpark and Delta Lake

A two-part data project on nearly 3 million New York City yellow taxi trips from January 2024:

- **Part 1 – ETL:** a PySpark pipeline that validates, cleans and transforms the raw trips, then saves them as a Delta table.
- **Part 2 – Business analysis:** a Jupyter notebook that joins the cleaned trips with the taxi zone lookup table to analyse them by location.

## Part 1: ETL pipeline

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

### Results

| | Rows | Share of raw |
|---|---|---|
| Raw trips | 2,964,624 | 100% |
| Removed: missing passenger count | 140,162 | 4.7% |
| Removed: other rules only | 100,674 | 3.4% |
| **Kept** | **2,723,788** | **91.9%** |

More than half of the removed trips were dropped because the passenger count was missing, so totals based on the cleaned data are lower than the raw totals.

## Part 2: Business analysis

The notebook `part2_etl/NYC_Taxi_Analytics.ipynb` combines two datasets:

| Dataset | Role | Contents |
|---|---|---|
| Cleaned taxi trips (from Part 1) | Fact table | One row per trip: times, distance, fares and location IDs |
| `taxi_zone_lookup.csv` | Dimension table | The borough and zone name for each location ID |

The trip data identifies locations only by number. Joining it with the lookup table on the location ID turns those numbers into real place names, so the trips can be analysed by borough and zone.

### Top pickup zones by revenue

![Top 10 pickup zones by revenue](part2_etl/top_pickup_zones.png)

The top 5 in detail:

| Pickup zone | Borough | Trips | Revenue | Average per trip |
|---|---|---|---|---|
| JFK Airport | Queens | 136,959 | $11.08M | $80.89 |
| LaGuardia Airport | Queens | 86,561 | $5.75M | $66.39 |
| Midtown Center | Manhattan | 134,965 | $3.23M | $23.97 |
| Upper East Side South | Manhattan | 135,460 | $2.67M | $19.73 |
| Times Sq/Theatre District | Manhattan | 98,960 | $2.66M | $26.87 |

- **Airports lead on revenue.** JFK and LaGuardia pickups brought in about $16.8 million in January 2024.
- **Trip value matters more than trip count.** JFK had about as many pickups as Midtown Center but earned 3.4 times as much, because its average trip was worth $80.89 compared with $23.97.

Revenue is the sum of `total_amount`, which includes tolls, taxes, surcharges and card tips as well as the fare.

## Tech stack

- Python 3.13
- PySpark 4.3.0
- Delta Lake 4.5.0
- Java 21
- Jupyter Notebook
- Matplotlib

## Project structure

```
.
├── data/                  # Not included in the repository
│   ├── yellow_tripdata_2024-01.parquet
│   ├── taxi_zone_lookup.csv
│   └── cleaned_taxi_data/     # Created by Part 1
├── part1_etl/
│   └── main.py
├── part2_etl/
│   ├── NYC_Taxi_Analytics.ipynb
│   └── top_pickup_zones.png
└── README.md
```

## How to run

1. Install Java, then the Python packages:

   ```bash
   pip install pyspark==4.3.0 delta-spark==4.5.0 notebook matplotlib
   ```

2. Download the January 2024 yellow taxi file and the Taxi Zone Lookup Table (CSV) from the [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) page and put both in `data/`.

3. Set up Hadoop for your system:
   - **Windows:** put `winutils.exe` and `hadoop.dll` in `C:\hadoop\bin`.
   - **macOS / Linux:** remove the `HADOOP_HOME` and `PATH` lines at the top of `main.py`.

4. Run Part 1 to create the cleaned table:

   ```bash
   python part1_etl/main.py
   ```

5. Open the Part 2 notebook and run all cells:

   ```bash
   jupyter notebook part2_etl/NYC_Taxi_Analytics.ipynb
   ```

The first run needs an internet connection to download the Delta Lake JARs. The cleaned table is saved to `data/cleaned_taxi_data`.

## Data source

The trip data and zone lookup table are published by the [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## Author

Seth Asante Kwarteng