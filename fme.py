import os
import requests
import base64
import sys
import sqlparse
import random, string
from bs4 import BeautifulSoup
from auth_helper import TokenFetcher
from redshift_connection import RedshiftConnection
from dotenv import load_dotenv
import queries_helper
from datetime import datetime


load_dotenv()


pgt_request_url = 'https://login.cgt.us/cas/serviceValidate'
pgt_url = 'https://fmapi.cgt.us/secure/receptor'
host_url = 'admin.fm.cgt.us'
tgt_request_url = 'https://login.cgt.us/cas/v1/tickets'
layout_search_url = 'https://fmapi.cgt.us/api/getFieldInfoByLayout'


def process_text(field_name):
    """Prepend an underscore to the field name if it starts with a number."""
    if field_name[0].isdigit():
        return f"_{field_name}"
    return field_name

client_name = 'aon_aof'
layout_name = process_text('aetna_eligibility_fixedlength_1000_v03')

pre_process_flag = 'False'
dev_bucket_flag = 'False'

vendor = layout_name.split('_')[0]
data_type = layout_name.split('_')[1]
stage = 'stage0' if pre_process_flag == 'False' else 'preFileProcess'
bucket_name = 'dasscrubinput' if dev_bucket_flag == 'False' else 'dev-dasscrubinput'
database_name = client_name[0]

schema_date = datetime.now().strftime('%Y%m%d')
schema_name = f'raw_{client_name}_' + ''.join(random.choices(string.ascii_letters, k=3))

layout_path = f's3://{bucket_name}/{client_name.upper()}/PA/{stage}/{client_name}/{vendor}/{data_type}/{layout_name}/'

redshift_connection = RedshiftConnection(host=os.getenv('DB_HOST'), port=int(os.getenv('DB_PORT')), database=database_name, user=os.getenv('DB_USER'), password=os.getenv('DB_PASSWORD'))
redshift_connection.connect()

token_fetcher = TokenFetcher(
    host_url=host_url,
    tgt_request_url=tgt_request_url,
    pgt_request_url=pgt_request_url,
    pgt_url=pgt_url,
    username=os.getenv('FME_USERNAME'),
    password=os.getenv('FME_PASSWORD')
)

# pgtIou_token = token_fetcher.get_token()
pgtIou_token = 'PGTIOU-9150-lTW0huI0uqWtSKvuyFbtkm4RJB3Yx3Zozuu3U-8962fmgXCHmUDmcu3htd4JF4hS2ew-inst-cas-prod-front01-xeb'

def create_schema(schema_date, schema_name):
    """Create schema using a dynamically generated query."""
    try:
        create_schema_query = queries_helper.get_create_schema_query(schema_date, schema_name)
        sql = redshift_connection.cursor.execute(create_schema_query).fetchone()[0]
        parsed_sql = sqlparse.split(sql)
        for statement in parsed_sql:
            redshift_connection.cursor.execute(statement)
        print(f"Schema {schema_name+'_'+schema_date} created successfully.")
    except Exception as e:
        print(f"Error creating schema: {e}")
        sys.exit(1)



if pgtIou_token:
    print(f"PGT IOU Token: {pgtIou_token}")
    params = {
        'layoutName': layout_name,
        'pgtIou': pgtIou_token,
        'client': 'admin'
    }
    fme_response = requests.get(layout_search_url, params=params)
    print('Status: ', fme_response.status_code)
    if fme_response.status_code == 200:
        fme_response = fme_response.json()
        client_info = [client['clientName'] for client in fme_response['data']['clientInfo']]

        first_client = fme_response['data']['clientInfo'][0]
        delimiter = first_client['delimiter']
        field_delimiter = first_client['fieldDelimiter']
        if delimiter != 'FIXEDLENGTH':
            if field_delimiter == "":
                final_delimiter = delimiter
            elif field_delimiter == '"':
                final_delimiter = f"{field_delimiter}{delimiter}{field_delimiter}"
        elif delimiter == 'FIXEDLENGTH':
            final_delimiter = 'Fixed'
        
        

        if client_name in client_info:
            print('layout exists for client')
            if 'delimited' in layout_name:
                mapping_info = [process_text(field['fieldName']) for field in fme_response['data']['fieldInfo']]
            elif 'fixedlength' in layout_name:
                mapping_info = [process_text(field['fieldName']+'-'+str(field['fieldLength'])) for field in fme_response['data']['fieldInfo']]
            # print(mapping_info)
            create_schema(schema_date, schema_name)
            source_import_query = queries_helper.get_source_import_query(schema_date, schema_name, layout_name, final_delimiter, layout_path, '\n'.join(mapping_info))
            sql = redshift_connection.cursor.execute(source_import_query).fetchone()[0]
            parsed_sql = sqlparse.split(sql)
            for statement in parsed_sql:
                try:
                    redshift_connection.cursor.execute(statement)
                except Exception as e:
                    print(f"Error executing stage import statement: {e}")
            print(f"Data loaded into {schema_name+'_'+schema_date+'.'+layout_name} successfully.")
        else:
            print('layout doesnt exists for client') 
else:
    print("Failed to fetch the PGT IOU Token.")


