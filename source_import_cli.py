import os
import requests
import base64
import sys
import sqlparse
import random, string
import boto3
import csv
import io
import tempfile
import posixpath
from bs4 import BeautifulSoup
from auth_helper import TokenFetcher
from redshift_connection import RedshiftConnection
from dotenv import load_dotenv
import queries_helper
from datetime import datetime
import argparse


class DataProcessor:
    def __init__(
        self,
        client_name,
        layout_name,
        pre_process_flag='False',
        dev_bucket_flag='False',
        data_type=None,
        database_name=None,
        vendor=None,
        run_transform='False',
        run_load='False'
    ):
        self.client_name = client_name
        self.layout_name = layout_name
        self.pre_process_flag = pre_process_flag
        self.dev_bucket_flag = dev_bucket_flag
        self.run_transform = run_transform
        self.run_load = run_load
        # self.database_name = database_name
        # self.data_type = data_type

        load_dotenv()

        # Setup base URLs and tokens
        self.pgt_request_url = os.getenv('PGT_REQUEST_URL')
        self.pgt_url = os.getenv('PGT_URL') 
        self.host_url = os.getenv('HOST_URL') 
        self.tgt_request_url = os.getenv('TGT_REQUEST_URL') 
        self.layout_search_url = os.getenv('LAYOUT_SEARCH_URL') 

        self.vendor = (vendor.lower() if vendor else layout_name.split('_')[0].lower())
        self.data_type = (data_type.lower() if data_type else layout_name.split('_')[1].lower())
       
        # layout_parts = layout_name.split('_')
        # if vendor:
        #     self.vendor = vendor.lower()
        # else:
        #     if len(layout_parts) < 2:
        #         print("Error: layout_name must contain vendor and data_type separated by '_' or provide --vendor/--data_type.")
        #         sys.exit(1)
        #     self.vendor = layout_parts[0].lower()

        # if data_type:
        #     self.data_type = data_type.lower()
        # else:
        #     if len(layout_parts) < 2:
        #         print("Error: layout_name must contain vendor and data_type separated by '_' or provide --vendor/--data_type.")
        #         sys.exit(1)
        #     self.data_type = layout_parts[1].lower()
        self.stage = 'stage0' if pre_process_flag == 'False' else 'preFileProcess'
        self.bucket_name = 'dasscrubinput' if dev_bucket_flag == 'False' else 'dev-dasscrubinput'
        self.database_name = (database_name.lower() if database_name else client_name[0].lower())
        self.schema_date = datetime.now().strftime('%Y%m%d')
        self.schema_name = f'raw_{client_name}_sk'  # Changed from random characters to "mb"

        self.layout_path = f's3://{self.bucket_name}/{client_name.upper()}/PA/{self.stage}/{client_name.lower()}/{self.vendor}/{self.data_type}/{self.layout_name}/'
        self.transformed_path = f"{self.layout_path.rstrip('/')}/transformed/"
      
        print('path', self.layout_path )
        # Redshift connection
        self.redshift_connection = RedshiftConnection(
            host=os.getenv('DB_HOST'),
            port=int(os.getenv('DB_PORT')),
            database=self.database_name,
            user=os.getenv('DB_USER'),
            password=os.getenv('DB_PASSWORD')
        )
        self.redshift_connection.connect()

        # Token Fetcher
        self.token_fetcher = TokenFetcher(
            host_url=self.host_url,
            tgt_request_url=self.tgt_request_url,
            pgt_request_url=self.pgt_request_url,
            pgt_url=self.pgt_url,
            username=os.getenv('FME_USERNAME'),
            password=os.getenv('FME_PASSWORD')
        )

        # Initialize the token
        self.pgtIou_token = self.token_fetcher.get_token()
        print('token', self.pgtIou_token)
        self.s3_client = boto3.client('s3')

    def process_text(self, field_name):
        """Prepend an underscore to the field name if it starts with a number."""
        if field_name[0].isdigit():
            return f"_{field_name}"
        return field_name

    def parse_s3_path(self, s3_path):
        if not s3_path.startswith('s3://'):
            raise ValueError(f"Invalid S3 path: {s3_path}")
        no_scheme = s3_path.replace('s3://', '', 1)
        bucket, key_prefix = no_scheme.split('/', 1)
        return bucket, key_prefix

    def normalize_csv_delimiter(self, delimiter):
        if delimiter == 'Fixed':
            return None
        if len(delimiter) >= 2 and delimiter[0] == '"' and delimiter[-1] == '"':
            return delimiter[1:-1]
        return delimiter

    def transform_row(self, row, header):
        """Default transform: strip whitespace and preserve all columns."""
        return {col: (row.get(col, '').strip() if isinstance(row.get(col, ''), str) else row.get(col, '')) for col in header}

    def transform_and_load(self, delimiter, header):
        csv_delimiter = self.normalize_csv_delimiter(delimiter)
        if not csv_delimiter:
            print("Transform skipped: FIXEDLENGTH layouts are not supported for CSV transform.")
            return

        src_bucket, src_prefix = self.parse_s3_path(self.layout_path)
        dst_bucket, dst_prefix = self.parse_s3_path(self.transformed_path)

        paginator = self.s3_client.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=src_bucket, Prefix=src_prefix)
        objects = []
        for page in pages:
            for item in page.get('Contents', []):
                key = item['Key']
                if key.endswith('/') or key.endswith('_SUCCESS'):
                    continue
                objects.append(key)

        if not objects:
            print(f"No source files found under {self.layout_path}")
            return

        for key in objects:
            filename = posixpath.basename(key)
            name, ext = os.path.splitext(filename)
            out_name = f"{name}_transformed{ext or '.csv'}"
            out_key = posixpath.join(dst_prefix, out_name)

            with tempfile.TemporaryDirectory() as tmp_dir:
                src_file = os.path.join(tmp_dir, filename)
                dst_file = os.path.join(tmp_dir, out_name)

                self.s3_client.download_file(src_bucket, key, src_file)

                with open(src_file, 'r', newline='', encoding='utf-8') as infile, \
                        open(dst_file, 'w', newline='', encoding='utf-8') as outfile:
                    reader = csv.DictReader(infile, delimiter=csv_delimiter)
                    writer = csv.DictWriter(outfile, fieldnames=header, delimiter=csv_delimiter)
                    writer.writeheader()
                    for row in reader:
                        writer.writerow(self.transform_row(row, header))

                if self.run_load == 'True':
                    self.s3_client.upload_file(dst_file, dst_bucket, out_key)
                    print(f"Transformed file uploaded to s3://{dst_bucket}/{out_key}")
                else:
                    print(f"Transform complete for {filename}. Load skipped.")


    def create_schema(self):
        """Create schema using a dynamically generated query."""
        try:
            create_schema_query = queries_helper.get_create_schema_query(self.schema_date, self.schema_name)
            sql = self.redshift_connection.cursor.execute(create_schema_query).fetchone()[0]
            parsed_sql = sqlparse.split(sql)
            for statement in parsed_sql:
                self.redshift_connection.cursor.execute(statement)
            print(f"Schema {self.schema_name}_{self.schema_date} created successfully.")
        except Exception as e:
            print(f"Error creating schema: {e}")
            sys.exit(1)

    def get_layout_info(self):
        """Fetch layout information using the PGT IOU token."""
        params = {
            'layoutName': self.layout_name,
            'pgtIou': self.pgtIou_token,
            'client': 'admin'
        }

        fme_response = requests.get(self.layout_search_url, params=params)
        
        if fme_response.status_code == 200:
            return fme_response.json()
        else:
            print(f"Error fetching layout info: {fme_response.status_code}")
            return None

    def process_layout(self):
        """Process the layout based on fetched layout information."""
        fme_response = self.get_layout_info()
        if not fme_response:
            return
        client_info = [client['clientName'] for client in fme_response['data']['clientInfo']]
        
        client_list = fme_response['data']['clientInfo']
        first_client = client_list[1] if len(client_list) > 1 else client_list[0]
        
        delimiter = first_client['delimiter']
        field_delimiter = first_client['fieldDelimiter']

        if delimiter != 'FIXEDLENGTH':
            if field_delimiter == "":
                final_delimiter = delimiter
            elif field_delimiter == '"':
                final_delimiter = f"{field_delimiter}{delimiter}{field_delimiter}"
        elif delimiter == 'FIXEDLENGTH':
            final_delimiter = 'Fixed'

        if self.client_name in client_info:
            print('Layout exists for client')
        else:
            print('Layout does not exist for client')
        
        if 'delimited' in self.layout_name:
            mapping_info = [self.process_text(field['fieldName']) for field in fme_response['data']['fieldInfo']]
        elif 'fixedlength' in self.layout_name:
            mapping_info = [self.process_text(f"{field['fieldName']}-{field['fieldLength']}") for field in fme_response['data']['fieldInfo']]

        self.create_schema()
        processed_layout_name = self.process_text(self.layout_name)
        source_import_query = queries_helper.get_source_import_query(
            self.schema_date, self.schema_name, processed_layout_name, final_delimiter, self.layout_path, '\n'.join(mapping_info)
        )
        sql = self.redshift_connection.cursor.execute(source_import_query).fetchone()[0]
        parsed_sql = sqlparse.split(sql)
        for statement in parsed_sql:
            try:
                self.redshift_connection.cursor.execute(statement)
            except Exception as e:
                print(f"Error executing stage import statement: {e}")
        print(f"Data loaded into {self.schema_name}_{self.schema_date}.{processed_layout_name} successfully.")
        if self.run_transform == 'True':
            self.transform_and_load(final_delimiter, [self.process_text(name.split('-')[0]) for name in mapping_info])


def main():
    parser = argparse.ArgumentParser(description="Process data layout information.")
    
    parser.add_argument('--client_name', required=True, help='The client name')
    parser.add_argument('--layout_name', required=True, help='The layout name')
    parser.add_argument('--vendor', help='The vendor name (optional). If not provided, will be derived from layout_name.')
    parser.add_argument('--data_type', help='The data type is optional and need to provided when we have vendorname containing "_". If not provided, will be derived from layout_name.')
    parser.add_argument('--database_name', help='The data type is optional . If not provided, will be derived from client_name.')
    parser.add_argument('--pre_process_flag', default='False', choices=['True', 'False'], help='Flag to set preprocessing mode (default: False)')
    parser.add_argument('--dev_bucket_flag', default='False', choices=['True', 'False'], help='Flag to use dev bucket (default: False)')
    parser.add_argument('--run_transform', default='False', choices=['True', 'False'], help='Run Python transform (default: False)')
    parser.add_argument('--run_load', default='False', choices=['True', 'False'], help='Upload transformed output to S3 (default: False)')
    


    args = parser.parse_args()

    processor = DataProcessor(
        client_name=args.client_name,
        layout_name=args.layout_name,
        vendor=args.vendor,
        pre_process_flag=args.pre_process_flag,
        dev_bucket_flag=args.dev_bucket_flag,
        database_name=args.database_name,
        data_type=args.data_type,
        run_transform=args.run_transform,
        run_load=args.run_load
    )
    processor.process_layout()


if __name__ == '__main__':
    main()
