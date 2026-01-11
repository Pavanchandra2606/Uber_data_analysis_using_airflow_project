# <span style = "color: lightblue;"> Uber_data_analysis_project_using_airflow</span>
<hr style="height:1px; background-color:lightcoral; border:none;">

This project demonstrates the use of Apache Airflow for orchestrating ETL workflows and PySpark for large-scale data processing, applied to Uber ride-hailing data. The goal is to clean, transform, and analyze Uber trip data to extract insights about trip completion, requests, driver activity, and peak demand periods.


# <span style = "color: #add8e6;"> 📊 Dataset & Features </span> 

<hr style="height:1px; background-color: lightcoral; border:none;">

The dataset for this project was sourced from Kaggle and contains Uber trip data, including trip requests, completed trips, unique drivers, and timestamps. It provides detailed information to analyze ride-hailing patterns, driver performance, and demand distribution across different days and times. The dataset was used for building a scalable ETL pipeline with Airflow and PySpark, allowing data cleaning, transformation, and feature engineering for subsequent analysis.

### *Features*

- Automated data pipeline using Airflow DAGs.

- Data cleaning, transformation, and feature engineering using PySpark.

Calculations of key metrics like:

- Maximum trips by a driver.

- Most trips completed on a single day.

- Peak trips in 24-hour windows.

- Requests and trips distribution across weekdays and weekends.

- Average trips per driver and busiest hours.

- Outputs saved in Parquet format for optimized storage and further analysis.

- Result summaries written to a text file for easy reporting.

# <span style = "color: #add8e6;">  ✔️ Requirements </span> 

<hr style="height:1px; background-color: lightcoral; border:none;">

The project requires the following Python packages:

- apache-airflow – For workflow orchestration and scheduling

- pyspark – For distributed data processing and transformations

- python-dateutil – For datetime handling

- logging – For logging (built-in in Python)

All other libraries used (builtins, datetime) are part of Python’s standard library.


# <span style = "color: #add8e6;">  🛠️ Tools and Technologies </span> 

<hr style="height:1px; background-color: lightcoral; border:none;">

- Apache Airflow: Orchestration and scheduling of ETL tasks in DAGs.

- PySpark: Scalable processing for large datasets.

- Docker: Containerization to manage Airflow resources and dependencies.

- Python: ETL logic, feature engineering, and data aggregation.

- Parquet: Efficient storage format for processed datasets.


# <span style = "color: #add8e6;">  ⚙️ Implementation </span> 

<hr style="height:1px; background-color: lightcoral; border:none;">

1.Load Data
- Reads raw Uber CSV data, identifies missing values, and forward-fills the Date column. Saves cleaned data in Parquet format.

2.Transform Data

- Converts string dates to proper Date and DateTime formats, creates timestamp features, and drops unnecessary columns.

3.Extend Numerical Data

- Calculates derived metrics like req_left_off, Req_act_gap, and drivers_left_off for deeper insights into trip and request gaps.

4.Data Calculation and Analysis

- Performs aggregation and analysis, including:

    - Driver-level total trips.

    - Daily and weekly trip and request analysis.

    - Weekend vs. weekday statistics.

    - Identification of busiest hours.

    - Weighted and simple average trips per driver.



# <span style = "color: #add8e6;">   📍 Conclusion </span> 

<hr style="height:1px; background-color: lightcoral; border:none;">

This project demonstrates an end-to-end ETL pipeline using Airflow and PySpark to process, transform, and analyze large-scale Uber trip data. The pipeline effectively handles data cleaning, feature engineering, and aggregation to provide actionable insights on trip patterns, driver activity, and demand distribution across time and days of the week. By leveraging automated workflows in Airflow and scalable processing in PySpark, the project ensures reproducibility, efficiency, and accuracy in handling large datasets. The results, stored in Parquet format and summarized in text outputs, provide a clear foundation for further analysis, reporting, and decision-making in ride-hailing operations.