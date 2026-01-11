from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql.functions import *
from pyspark.sql.types import DateType
from pyspark.sql import *
import builtins
import logging


def load_data():
    try:
        spark = SparkSession.builder.appName("uberDataAnalysis").getOrCreate()
        df = spark.read.csv("/opt/airflow/datasets/uber_fare_dataset/dataset.csv", header=True, inferSchema=True)
        df.select([count(when(col(c).isNull(), c)).alias(c) for c in df.columns]).show()
        window_spec = Window.rowsBetween(Window.unboundedPreceding, 0)
        # flling the values of the Date column
        forward_fill_date = last(df['Date'], ignorenulls=True).over(window_spec)
        # replacing the original Date column with repllaced Date column 
        df = df.withColumn('Date', forward_fill_date)
        df.select([count(when(col(c).isNull(), c)).alias(c) for c in df.columns]).show()
        df.coalesce(1).write.mode("overwrite").parquet("./datasets/uber_cleaned.parquet")
        spark.stop()
    except Exception as e:
        logging.error(f"Error in the load data task: {e}", exc_info=True)
        raise


def transform_data():
    try:
        spark = SparkSession.builder.appName("uberDataAnalysis").getOrCreate()
        df = spark.read.parquet("/opt/airflow/datasets/uber_cleaned.parquet", header=True, inferSchema=True)
        # converting date column to datetime 
        df = df.withColumn("Date", trim(col("Date")))
        df = df.withColumn("Date", 
                   regexp_replace(col("Date"), f"(?i)Sep", '09'))

        df = df.withColumn("Date", 
                   regexp_replace(col("Date"), f"-12" ,"-2012"))
        df = df.withColumn("Date", to_date(col("Date"), 'd-M-yyyy').cast('date'))
        df = df.withColumn("Time",concat(lpad(col("Time (Local)").cast('string'), 2 ,"0"), lit(":00:00")))
        df =df.withColumn("DateTime", to_timestamp(concat_ws(" ", col("Date"), col("Time")), 'yyyy-MM-dd HH:mm:ss'))
        # removing unwanted columns
        df= df.drop("Time (Local)")
        df =df.drop('Time')
        df.coalesce(1).write.mode("overwrite").parquet("./datasets/uber_transformed.parquet")
        spark.stop()
    except Exception as e:
        logging.error(f'Error in the transform data task: {e}', exc_info=True)
        raise

def extend_numerical_data():
    try:
        spark = SparkSession.builder.appName("uberDataAnalysis").getOrCreate()
        df  = spark.read.parquet("/opt/airflow/datasets/uber_transformed.parquet", header=True, inferSchema=True)
        df = df.withColumn("req_left_off", (col("Requests ")-col("Completed Trips ")))
        df = df.withColumn("Req_act_gap", (col("Eyeballs ")-col("Requests ")))
        df = df.withColumn("drivers_left_off", (col("Unique Drivers")-col("Requests ")))
        df.coalesce(1).write.mode("overwrite").parquet("./datasets/uber_transformed_numerical.parquet")
        spark.stop()
    except Exception as e:
        logging.error(f'Error of the extend numerical task: {e}', exc_info=True)
        raise

def calculation_data():
    try:
        spark = SparkSession.builder.appName("uberDataAnalysis").getOrCreate()
        df  = spark.read.parquet("/opt/airflow/datasets/uber_transformed_numerical.parquet", header=True, inferSchema=True)
        # total completed trips by each driver
        drivers_data = df.groupBy("Unique Drivers") \
            .sum("Completed Trips ") \
                .withColumnRenamed("sum(Completed Trips )", "Total_trips_completed")

        drivers_completed_trips = df.groupBy("Unique Drivers") \
            .agg(sum("Completed Trips ") \
                .alias("Total_trips_completed"))
        # maximum trips by a driver 
        maximum_trips = drivers_completed_trips.agg(max("Total_trips_completed")) \
            .first()['max(Total_trips_completed)']
        # maximun trips done by a driver  
        maximum_trips_driver = drivers_completed_trips.orderBy("Total_trips_completed", ascending = False) \
        .select("unique Drivers") \
            .first()["unique Drivers"]
        date_completed_trips = df.groupBy("Date") \
            .agg(sum("Completed Trips ").alias("date_completed_trips"))

        most_comp_trips = date_completed_trips.orderBy("date_completed_trips", ascending=False) \
            .first()["date_completed_trips"]

        most_trips_comp_date = date_completed_trips.orderBy("date_completed_trips", ascending=False) \
            .first()["Date"]
        
        winspec = Window.orderBy("DateTime").rowsBetween(0, 23) # creatig a window of 24 
        cumulative_24hours_trips = df.withColumn("trips_24", sum(col("Completed Trips ")).over(winspec)) # calculating the cumulative sum of completed trips for 24 hours
        highest_trips24 = cumulative_24hours_trips.agg(max("trips_24")).first()['max(trips_24)'] # finding the maximum value
        date_time_object = df.orderBy("Requests ", ascending= False).first()['DateTime']
        maximum_requests = df.agg(max("Requests ")).first()["max(Requests )"]
        total_trips_request = df.groupBy("Date") \
        .agg(
            sum("Completed Trips ").alias("date_completed_trips"), 
            sum("Requests ").alias("date_request"),
            sum("req_left_off").alias("date_left_out")
            )

        total_trips_request = total_trips_request.withColumn('Day_of_week', weekday("Date"))

        total_trips_request = total_trips_request.groupBy("Day_of_week") \
        .agg(
            sum('date_completed_trips').alias('weekday_trips'),
            sum('date_request').alias('weekday_requests'),
            sum('date_left_out').alias('weekday_left_off')
            )

        weekdays_dict = {
            0: 'Monday',
            1:'Tuesday',
            2:'wednesday',
            3:'Thursday',
            4:'Friday',
            5:'Saturday',
            6:'Sunday'
        }
        total_trips_request = total_trips_request.withColumn('day_of_week', coalesce(
        *[when(col('Day_of_week')== k , lit(v)) for k, v in weekdays_dict.items()]
        ))

        total_trips = total_trips_request.agg(sum('weekday_trips')).first()['sum(weekday_trips)']
        total_requests = total_trips_request.agg(sum('weekday_requests')).first()['sum(weekday_requests)']
        total_left_off = total_trips_request.agg(sum('weekday_left_off')).first()['sum(weekday_left_off)']

        df_weekend = total_trips_request.filter(col('day_of_week').isin('Saturday','Sunday')) \
        .groupBy() \
        .agg(sum('weekday_trips').alias('weekend_trips'),
            sum('weekday_requests').alias('weekend_requests'),
            sum('weekday_left_off').alias('weekend_left_off'))

        num_weekend_requests = df_weekend.first()['weekend_requests']
        num_weekend_trips = df_weekend.first()['weekend_trips']
        num_weekend_left_off = df_weekend.first()['weekend_left_off']

        percentage_requests_weekend = (num_weekend_requests / total_requests) * 100
        percentage_trips_weekend = (num_weekend_trips / total_trips) * 100
        percentage_left_off_weekend = (num_weekend_left_off / total_left_off) * 100

        df_weekday = total_trips_request.filter(~col('day_of_week').isin('Saturday','Sunday')) \
            .groupBy() \
            .agg(sum('weekday_trips').alias('weekdays_trips'),
            sum('weekday_requests').alias('weekdays_requests'),
            sum('weekday_left_off').alias('weekdays_left_off'))

        num_weekday_requests = df_weekday.first()['weekdays_requests']
        num_weekday_trips = df_weekday.first()['weekdays_trips']
        num_weekday_left_off = df_weekday.first()['weekdays_left_off']

        percentage_requests_weekday = (num_weekday_requests / total_requests) * 100
        percentage_trips_weekday = (num_weekday_trips / total_trips) * 100
        percentage_left_off_weekday = (num_weekday_left_off / total_left_off) * 100

        df_avg_trips_per_driver = df.withColumn('trips_completed_per_driver', try_divide(col('Completed Trips '),col('Unique Drivers') )) \
            .groupBy("Date") \
            .agg(
            sum('Unique Drivers').alias('total_drivers'),
            sum('Completed Trips ').alias('total_trips'),
            sum(col('trips_completed_per_driver')*col('Completed Trips ')).alias('weighted_total_trips'),
            avg(col('trips_completed_per_driver')).alias('simple_avg_trips')
            ) \
            .withColumn('Weighted_avg_trips_per_driver', try_divide(col('total_trips'), col('total_drivers'))) \
            .withColumn('Weighted_avg_trips_per_day', try_divide(col('weighted_total_trips'), col('total_trips')))

        df_avg_trips_per_driver.coalesce(1).write.mode("overwrite").parquet("./datasets/uber_drivers_average.parquet")
        df_specfic_weekend = df.filter(
            ((dayofweek('Datetime')== 5) & (hour("DateTime") >= 16)) | 
            ((dayofweek('DateTime') == 6))  | 
            ((dayofweek('DateTime') == 7) & (hour('Datetime') < 3))
        )
        total_zeroes = df.agg(sum('Zeroes ')).collect()[0][0]
        weekend_zeroes = df_specfic_weekend.agg(sum('Zeroes ')).collect()[0][0]
        percentage_weekend_zeroes = builtins.round((weekend_zeroes / total_zeroes) * 100, 3)

        df_epoches =  df.withColumn("epoch_seconds", unix_timestamp("DateTime")).orderBy("epoch_seconds")
        winspec = Window.orderBy('epoch_seconds').rangeBetween(0,8*3600)
        df_8hr = df_epoches.withColumn("Requests_8hr", sum("Requests ").over(winspec))
        busiest_8hr = df_8hr.orderBy(col("Requests_8hr").desc()).first()
        
        window_rank = Window.partitionBy('Date').orderBy(col('Requests_8hr').desc())
        busiset_8hr_each_day = df_8hr.withColumn('rank_order', row_number().over(window_rank)) \
        .filter(col('rank_order')==1) \
        .select(
            "Date",
            "DateTime",
            "Requests_8hr"
        )\
        .orderBy("Date")

        busiset_8hr_each_day.coalesce(1).write.mode("overwrite").parquet("./datasets/uber_busiset_8hr_each_day.parquet")






        result_text = (f"The driver who has maximum number of trips is: {maximum_trips_driver}.\n"
                    f"The number of trips completed by the driver {maximum_trips_driver} is: {maximum_trips}.\n"
                    f"The most trips completed in a single date is: {most_trips_comp_date} are: {most_comp_trips} trips.\n"
                    f"The highest number of trips down in 24 hours time frame is: {highest_trips24}.\n"
                    f"the maximum number of requests received in an hour is {maximum_requests} and recieved on {date_time_object}.\n"
                    f"The percentage of requests received in the weekend is: {percentage_requests_weekend}.\n"
                    f"The percentage of trips completed in the weekend is: {percentage_trips_weekend}.\n"
                    f"The percentage of left off occurred in the weekend is: {percentage_left_off_weekend}.\n"
                    f"The percentage of requests received in the weekday is: {percentage_requests_weekday}.\n"
                    f"The percentage of trips completed in the weekday is: {percentage_trips_weekday}.\n"
                    f"The percentage of left off occurred in the weekday is: {percentage_left_off_weekday}.\n"
                    f"The percentage of weekend zeroes are: {percentage_weekend_zeroes}%.\n"
                    f"The bussisest hour start from: {busiest_8hr['DateTime']} and total request received: {busiest_8hr['Requests_8hr']}."
                    )
        
        with open("/opt/airflow/datasets/result.txt", 'w') as f:
            f.write(result_text)

        logging.info(result_text)
    except Exception as e:
        logging.error(f"Error of the calculation of data task: {e}", exc_info=True)
        raise

default_args ={
    'owner' : 'airflow',
    'depends_on_past':False,
    'retries':1
}

with DAG(dag_id= "Uber_data_analysis", default_args = default_args, start_date=datetime(2025,11,18), schedule='05 12 * * *', catchup=False) as dag:
    loading_data_task = PythonOperator(task_id='Load_data', python_callable=load_data)
    transform_data_task = PythonOperator(task_id='Transform_data', python_callable=transform_data)
    extend_numerical_data_task = PythonOperator(task_id='Extending_numerical_data', python_callable=extend_numerical_data)
    data_calculation_task = PythonOperator(task_id='Data_calculation', python_callable=calculation_data)

    loading_data_task >> transform_data_task >> extend_numerical_data_task >> data_calculation_task