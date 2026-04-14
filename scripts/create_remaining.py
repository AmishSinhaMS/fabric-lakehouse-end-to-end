import json, os

ws = '9dbb0095-7053-43b0-9657-8ec451dc4c69'
bronze = '13296ebe-c847-4529-87df-0c698d2adf1e'
silver = 'fa7d0e62-1cda-461f-aec1-806fe4fc10f7'
gold = '8fc35a29-90c6-4da2-9fb2-f2b0f6464df6'

cells = [
    # Cell 1: Discounts (with better error handling)
    "from pyspark.sql.functions import *\ntry:\n    dfd = spark.read.option('header','true').option('inferSchema','true').csv('Files/NYC-Taxi-Discounts-Per-Day.csv')\n    print(f'Discount rows: {dfd.count()}')\n    dfd = dfd.withColumn('dt', to_date(col('date')))\n    for tag in ['201501', '202301']:\n        df = spark.table(f'silvercleansed.green{tag}_cleansed')\n        j = df.withColumn('pdate', to_date(col('lpep_pickup_datetime').cast('timestamp')))\n        j = j.join(dfd, j['pdate']==dfd['dt'], 'left')\n        j = j.withColumn('discount_amt', when(col('discount').isNotNull(), col('fare_amount')*col('discount')/100).otherwise(lit(0.0)))\n        j = j.withColumn('final_fare', col('fare_amount') - col('discount_amt'))\n        j.drop('dt','date','pdate').write.mode('overwrite').format('delta').saveAsTable(f'silvercleansed.green{tag}_discounts')\n        print(f'{tag}_discounts: done')\nexcept Exception as e:\n    print(f'Discount error: {e}')\n    import traceback; traceback.print_exc()\nprint('Discount step complete')",

    # Cell 2: ML training (smaller dataset)
    "from pyspark.ml.feature import VectorAssembler\nfrom pyspark.ml.regression import GBTRegressor\nfrom pyspark.ml import Pipeline\ndf_ml = spark.table('silvercleansed.green201501_cleansed')\ndf_ml = df_ml.withColumn('pu', col('lpep_pickup_datetime').cast('timestamp')).withColumn('do_ts', col('lpep_dropoff_datetime').cast('timestamp'))\ndf_ml = df_ml.withColumn('trip_duration', (unix_timestamp('do_ts') - unix_timestamp('pu'))/60.0)\ndf_ml = df_ml.filter('trip_duration > 1 AND trip_duration < 120')\ndf_ml = df_ml.withColumn('pickupHour', hour('pu')).withColumn('pickupDOW', dayofweek('pu')).withColumn('pax', col('passenger_count').cast('double'))\nprint(f'ML rows: {df_ml.count()}')\nassembler = VectorAssembler(inputCols=['trip_distance','fare_amount','pickupHour','pickupDOW','pax'], outputCol='features', handleInvalid='skip')\ngbt = GBTRegressor(featuresCol='features', labelCol='trip_duration', predictionCol='predictedtrip_duration', maxIter=10, maxDepth=4)\nmodel = Pipeline(stages=[assembler, gbt]).fit(df_ml.limit(15000))\nprint('Model trained')",

    # Cell 3: Gold predictions
    "df23s = spark.table('silvercleansed.green202301_cleansed')\ndf23s = df23s.withColumn('pu', col('lpep_pickup_datetime').cast('timestamp')).withColumn('do_ts', col('lpep_dropoff_datetime').cast('timestamp'))\ndf23s = df23s.withColumn('trip_duration', (unix_timestamp('do_ts') - unix_timestamp('pu'))/60.0).filter('trip_duration > 1 AND trip_duration < 120')\ndf23s = df23s.withColumn('pickupHour', hour('pu')).withColumn('pickupDOW', dayofweek('pu')).withColumn('pickupDate', to_date('pu')).withColumn('weekDayName', date_format('pu', 'EEEE'))\ndf23s = df23s.withColumn('timeBins', when(col('pickupHour').between(6,11),'Morning').when(col('pickupHour').between(12,17),'Afternoon').when(col('pickupHour').between(18,22),'Evening').otherwise('Night'))\ndf23s = df23s.withColumn('pax', col('passenger_count').cast('double'))\npreds = model.transform(df23s)\ngold = preds.select('VendorID','lpep_pickup_datetime','lpep_dropoff_datetime','passenger_count','trip_distance','fare_amount','tip_amount','total_amount','trip_duration','predictedtrip_duration','pickupHour','pickupDOW','pickupDate','weekDayName','timeBins')\ngold.write.mode('overwrite').format('delta').saveAsTable('goldcurated.greentaxi_predicted')\ncnt = spark.table('goldcurated.greentaxi_predicted').count()\nprint(f'GOLD greentaxi_predicted: {cnt} rows')\nprint('MEDALLION COMPLETE!')"
]

def make_cell(src):
    return {'cell_type': 'code', 'source': [src], 'outputs': [], 'execution_count': None, 'metadata': {}}

nb = {
    'cells': [make_cell(c) for c in cells],
    'metadata': {
        'language_info': {'name': 'python'},
        'kernel_info': {'name': 'synapse_pyspark'},
        'kernelspec': {'display_name': 'Synapse PySpark', 'language': 'Python', 'name': 'synapse_pyspark'},
        'dependencies': {'lakehouse': {'known_lakehouses': [{'id': bronze}, {'id': silver}, {'id': gold}], 'default_lakehouse': bronze, 'default_lakehouse_name': 'bronzerawdata', 'default_lakehouse_workspace_id': ws}}
    },
    'nbformat': 4,
    'nbformat_minor': 5
}

d = r'C:\Users\amishsinha\temp\taxi-data\etl-remaining.Notebook'
os.makedirs(d, exist_ok=True)
with open(os.path.join(d, 'notebook-content.ipynb'), 'w') as f:
    json.dump(nb, f, indent=2)

plat = {'$schema': 'https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json', 'metadata': {'type': 'Notebook', 'displayName': 'etl-remaining'}, 'config': {'version': '2.0', 'logicalId': '00000000-0000-0000-0000-000000000000'}}
with open(os.path.join(d, '.platform'), 'w') as f:
    json.dump(plat, f, indent=2)
print('etl-remaining notebook created')
