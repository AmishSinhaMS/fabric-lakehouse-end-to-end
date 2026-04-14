import json, os

ws = '9dbb0095-7053-43b0-9657-8ec451dc4c69'
gold = '8fc35a29-90c6-4da2-9fb2-f2b0f6464df6'

cell1 = """# Push gold data to Power BI dataset
import requests, json
from notebookutils import mssparkutils

# Get PBI token
token = mssparkutils.credentials.getToken('https://analysis.windows.net/powerbi/api')
headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}

ws_id = '9dbb0095-7053-43b0-9657-8ec451dc4c69'
dataset_id = '817d86fd-74cd-453b-b546-be66fdcc2ab8'

# Read gold table
df = spark.table('goldcurated.greentaxi_predicted')
total = df.count()
print(f'Total gold rows: {total}')

# Push in batches of 10000
batch_size = 10000
rows_list = df.limit(50000).collect()  # Limit to 50K for Push dataset
print(f'Pushing {len(rows_list)} rows...')

for i in range(0, len(rows_list), batch_size):
    batch = rows_list[i:i+batch_size]
    payload = {'rows': []}
    for r in batch:
        row = {
            'VendorID': int(r['VendorID']) if r['VendorID'] else 0,
            'passenger_count': float(r['passenger_count']) if r['passenger_count'] else 0,
            'trip_distance': float(r['trip_distance']) if r['trip_distance'] else 0,
            'fare_amount': float(r['fare_amount']) if r['fare_amount'] else 0,
            'tip_amount': float(r['tip_amount']) if r['tip_amount'] else 0,
            'total_amount': float(r['total_amount']) if r['total_amount'] else 0,
            'trip_duration': float(r['trip_duration']) if r['trip_duration'] else 0,
            'predictedtrip_duration': float(r['predictedtrip_duration']) if r['predictedtrip_duration'] else 0,
            'pickupHour': int(r['pickupHour']) if r['pickupHour'] else 0,
            'pickupDOW': int(r['pickupDOW']) if r['pickupDOW'] else 0,
            'pickupDate': str(r['pickupDate']) + 'T00:00:00' if r['pickupDate'] else '2023-01-01T00:00:00',
            'weekDayName': str(r['weekDayName']) if r['weekDayName'] else '',
            'timeBins': str(r['timeBins']) if r['timeBins'] else ''
        }
        payload['rows'].append(row)
    
    resp = requests.post(f'https://api.powerbi.com/v1.0/myorg/groups/{ws_id}/datasets/{dataset_id}/tables/greentaxi_predicted/rows', headers=headers, json=payload)
    print(f'Batch {i//batch_size + 1}: {resp.status_code} ({len(batch)} rows)')

print('Push complete!')"""

def make_cell(src):
    return {'cell_type': 'code', 'source': [src], 'outputs': [], 'execution_count': None, 'metadata': {}}

nb = {
    'cells': [make_cell(cell1)],
    'metadata': {
        'language_info': {'name': 'python'},
        'kernel_info': {'name': 'synapse_pyspark'},
        'kernelspec': {'display_name': 'Synapse PySpark', 'language': 'Python', 'name': 'synapse_pyspark'},
        'dependencies': {'lakehouse': {'known_lakehouses': [{'id': gold}], 'default_lakehouse': gold, 'default_lakehouse_name': 'goldcurated', 'default_lakehouse_workspace_id': ws}}
    },
    'nbformat': 4, 'nbformat_minor': 5
}

d = r'C:\Users\amishsinha\temp\taxi-data\push-to-pbi.Notebook'
os.makedirs(d, exist_ok=True)
with open(os.path.join(d, 'notebook-content.ipynb'), 'w') as f:
    json.dump(nb, f, indent=2)
plat = {'$schema': 'https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json', 'metadata': {'type': 'Notebook', 'displayName': 'push-to-pbi'}, 'config': {'version': '2.0', 'logicalId': '00000000-0000-0000-0000-000000000000'}}
with open(os.path.join(d, '.platform'), 'w') as f:
    json.dump(plat, f, indent=2)
print('push-to-pbi notebook ready')
