import boto3 
import json 
import csv 
import time 
from datetime import datetime 

# Initialize Kinesis client 
kinesis = boto3.client('kinesis', region_name='us-east-1') 

def send_to_kinesis(): 
# Read sample data 
    with open('sales-data.csv', 'r') as file: 
        reader = csv.DictReader(file) 
        for row in reader: 
            # Add current timestamp 
            row['processing_time'] = datetime.utcnow().isoformat() 

            # Send to Kinesis 
            response = kinesis.put_record( 
            StreamName='sales-data-stream', 
            Data=json.dumps(row), 
            PartitionKey=row['customer_id']) 

        print(f"Sent record: {row['order_id']}, Sequence: {response['SequenceNumber']}") 
        time.sleep(2)  

# Simulate real-time streaming 
if __name__ == "__main__": 
    send_to_kinesis()