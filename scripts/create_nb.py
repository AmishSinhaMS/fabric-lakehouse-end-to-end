import json, os

ws = '9dbb0095-7053-43b0-9657-8ec451dc4c69'
bronze = '13296ebe-c847-4529-87df-0c698d2adf1e'
silver = 'fa7d0e62-1cda-461f-aec1-806fe4fc10f7'
gold = '8fc35a29-90c6-4da2-9fb2-f2b0f6464df6'

cells_code = [
    # Cell 1: Bronze to Silver cleanse
    "df15 = spark.sql('SELECT * FROM bronzerawdata.green201501').filter('fare_amount > 0 AND trip_distance > 0 AND passenger_count > 0').dropDuplicates()\ndf15.write.mode('overwrite').format('delta').saveAsTable('silvercleansed.green201501_cleansed')\nprint(f'201501_cleansed: {df15.count()}')\ndf23 = spark.sql('SELECT * FROM bronzerawdata.green202301').filter('fare_amount > 0 AND trip_distance > 0 AND passenger_count > 0').dropDuplicates()\ndf23.write.mode('overwrite').format('delta').saveAsTable('silvercleansed.green202301_cleansed')\nprint(f'202301_cleansed: {df23.count()}')\nprint('Silver cleanse done')",

    # Cell 2: Aggregations
    "from pyspark.sql.functions import *\nfor tag in ['201501', '202301']:\n    df = spark.table(f'silvercleansed.green{tag}_cleansed')\n    yr_mn = f'{tag[:4]}_{tag[4:]}'\n    agg = df.withColumn('m', month('lpep_pickup_datetime')).withColumn('y', year('lpep_pickup_datetime')).groupBy('y','m').agg(round(avg('fare_amount'),2).alias('avg_fare'), round(avg('trip_distance'),2).alias('avg_dist'), round(avg('tip_amount'),2).alias('avg_tip'))\n    agg.write.mode('overwrite').format('delta').saveAsTable(f'silvercleansed.green{tag}_avg_fare_per_month_{yr_mn}')\n    print(f'avg_fare_{yr_mn}: done')\nprint('Aggregations done')",

    # Cell 3: Discounts
    "try:\n    dfd = spark.read.option('header','true').option('inferSchema','true').csv('Files/NYC-Taxi-Discounts-Per-Day.csv')\n    dfd = dfd.withColumn('dt', to_date(col('date'),'yyyy-MM-dd'))\n    for tag in ['201501', '202301']:\n        df = spark.table(f'silvercleansed.green{tag}_cleansed')\n        j = df.withColumn('pdate', to_date(col('lpep_pickup_datetime').cast('timestamp')))\n        j = j.join(dfd, j['pdate']==dfd['dt'], 'left')\n        j = j.withColumn('discount_amt', when(col('discount').isNotNull(), col('fare_amount')*col('discount')/100).otherwise(lit(0.0)))\n        j = j.withColumn('final_fare', col('fare_amount') - col('discount_amt'))\n        j.write.mode('overwrite').format('delta').saveAsTable(f'silvercleansed.green{tag}_discounts')\n        print(f'{tag}_discounts: done')\nexcept Exception as e:\n    print(f'Discount skip: {e}')\nprint('SILVER COMPLETE')",

    # Cell 4: ML model training
    "from pyspark.ml.feature import VectorAssembler\nfrom pyspark.ml.regression import GBTRegressor\nfrom pyspark.ml import Pipeline\ndf_ml = spark.table('silvercleansed.green201501_cleansed')\ndf_ml = df_ml.withColumn('pu', col('lpep_pickup_datetime').cast('timestamp'))\ndf_ml = df_ml.withColumn('do', col('lpep_dropoff_datetime').cast('timestamp'))\ndf_ml = df_ml.withColumn('trip_duration', (unix_timestamp('do') - unix_timestamp('pu'))/60.0)\ndf_ml = df_ml.filter('trip_duration > 1 AND trip_duration < 120')\ndf_ml = df_ml.withColumn('pickupHour', hour('pu')).withColumn('pickupDOW', dayofweek('pu')).withColumn('pax', col('passenger_count').cast('double'))\nassembler = VectorAssembler(inputCols=['trip_distance','fare_amount','pickupHour','pickupDOW','pax'], outputCol='features', handleInvalid='skip')\ngbt = GBTRegressor(featuresCol='features', labelCol='trip_duration', predictionCol='predictedtrip_duration', maxIter=10, maxDepth=4)\nmodel = Pipeline(stages=[assembler, gbt]).fit(df_ml.limit(20000))\nprint('Model trained')",

    # Cell 5: Gold predictions
    "df23s = spark.table('silvercleansed.green202301_cleansed')\ndf23s = df23s.withColumn('pu', col('lpep_pickup_datetime').cast('timestamp')).withColumn('do', col('lpep_dropoff_datetime').cast('timestamp'))\ndf23s = df23s.withColumn('trip_duration', (unix_timestamp('do') - unix_timestamp('pu'))/60.0).filter('trip_duration > 1 AND trip_duration < 120')\ndf23s = df23s.withColumn('pickupHour', hour('pu')).withColumn('pickupDOW', dayofweek('pu')).withColumn('pickupDate', to_date('pu')).withColumn('weekDayName', date_format('pu', 'EEEE'))\ndf23s = df23s.withColumn('timeBins', when(col('pickupHour').between(6,11),'Morning').when(col('pickupHour').between(12,17),'Afternoon').when(col('pickupHour').between(18,22),'Evening').otherwise('Night'))\ndf23s = df23s.withColumn('pax', col('passenger_count').cast('double'))\npreds = model.transform(df23s)\ngold = preds.select('VendorID','lpep_pickup_datetime','lpep_dropoff_datetime','passenger_count','trip_distance','fare_amount','tip_amount','total_amount','trip_duration','predictedtrip_duration','pickupHour','pickupDOW','pickupDate','weekDayName','timeBins')\ngold.write.mode('overwrite').format('delta').saveAsTable('goldcurated.greentaxi_predicted')\ncnt = spark.table('goldcurated.greentaxi_predicted').count()\nprint(f'GOLD greentaxi_predicted: {cnt} rows')\nprint('MEDALLION ARCHITECTURE COMPLETE!')"
]

def make_cell(src):
    return {'cell_type': 'code', 'source': [src], 'outputs': [], 'execution_count': None, 'metadata': {}}

nb = {
    'cells': [make_cell(c) for c in cells_code],
    'metadata': {
        'language_info': {'name': 'python'},
        'kernel_info': {'name': 'synapse_pyspark'},
        'kernelspec': {'display_name': 'Synapse PySpark', 'language': 'Python', 'name': 'synapse_pyspark'},
        'dependencies': {'lakehouse': {'known_lakehouses': [{'id': bronze}, {'id': silver}, {'id': gold}], 'default_lakehouse': bronze, 'default_lakehouse_name': 'bronzerawdata', 'default_lakehouse_workspace_id': ws}}
    },
    'nbformat': 4,
    'nbformat_minor': 5
}

d = r'C:\Users\amishsinha\temp\taxi-data\full-etl.Notebook'
os.makedirs(d, exist_ok=True)
with open(os.path.join(d, 'notebook-content.ipynb'), 'w') as f:
    json.dump(nb, f, indent=2)

plat = {'$schema': 'https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json', 'metadata': {'type': 'Notebook', 'displayName': 'full-etl'}, 'config': {'version': '2.0', 'logicalId': '00000000-0000-0000-0000-000000000000'}}
with open(os.path.join(d, '.platform'), 'w') as f:
    json.dump(plat, f, indent=2)
print('full-etl notebook created')
