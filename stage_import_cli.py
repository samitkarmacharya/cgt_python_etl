import os
import sys
import sqlparse
import random, string
from redshift_connection import RedshiftConnection
from datetime import datetime
from dotenv import load_dotenv



load_dotenv()


class RedshiftETL:
    def __init__(self, host, port, database, user, password):
        self.redshift_connection = RedshiftConnection(host, port, database, user, password)
        self.schema_date = None
        self.schema_name = None
        self.data_type = None
        self.stage = None
    

    def connect(self):
        """Establish the connection to Redshift."""
        self.redshift_connection.connect()


    def get_create_schema_query(self, schema_date, schema_name):
        return f"""
        select create_schema(
            '{schema_date}',
            '{schema_name}',
            '');
        """


    def get_stage_import_query(self, data_type, schema_date, schema_name, stage, dump_path):
        stage_prefix = 'perm_stage' if stage == '3' else 'perm_stage1'
    
        # Define the suffix for each data_type
        valid_data_types = [
            'Eligibility', 'Medical', 'Pharmacy', 'Biometric', 'Contentagnostic',
            'Dental', 'Disability', 'Hra', 'Lab', 'Participation', 'Provider', 'Vendor', 'Vision','Iepisodes'
        ]

        # Check if data_type is valid
        if data_type not in valid_data_types:
            print(f"Invalid data_type: {data_type}")
            sys.exit(1)

        # Construct the final data_type string
        self.data_type = f"{stage_prefix}_{data_type}_530"
    
        # Generate and return the query
        return f"""
        select {self.data_type}(
            '{self.schema_date}',
            '{self.schema_name}',
            '{dump_path}');
        """
    

    def create_schema(self, schema_date, schema_name):
        """Create schema using a dynamically generated query."""
        try:
            create_schema_query = self.get_create_schema_query(schema_date, schema_name)
            sql = self.redshift_connection.cursor.execute(create_schema_query).fetchone()[0]
            parsed_sql = sqlparse.split(sql)
            for statement in parsed_sql:
                self.redshift_connection.cursor.execute(statement)
            print(f"Schema {self.schema_name+'_'+self.schema_date} created successfully.")
        except Exception as e:
            print(f"Error creating schema: {e}")
            sys.exit(1)
    
    def load_stage_data(self, data_type, file_path, stage):
        try:
            schema_name = file_path.split("/")[6]
            fixed_suffix = 'sk'  # Replaces the random characters
            self.schema_name = schema_name + '_' + fixed_suffix
            self.schema_date = datetime.today().strftime('%Y%m%d')
            self.create_schema(self.schema_date, self.schema_name)
            self.stage = stage
        except Exception as e:
            print(f'Error while creating schema: ', e)
            sys.exit(1)




        """Load data into the stage from a specified file."""
        try:
            stage_import_query = self.get_stage_import_query(data_type, self.schema_date, self.schema_name, self.stage, file_path)
            sql = self.redshift_connection.cursor.execute(stage_import_query).fetchone()[0]
            parsed_sql = sqlparse.split(sql)
            for statement in parsed_sql:
                try:
                    self.redshift_connection.cursor.execute(statement)
                except Exception as e:
                    print(f"Error executing stage import statement: {e}")
                    sys.exit(1) 
            print(f"Data loaded into {self.schema_name+'_'+self.schema_date+'.'+self.data_type.rsplit('_', 1)[0]} successfully.")
        except Exception as e:
            print(f"Error loading data into stage: {e}")
    

    def close_connection(self):
        """Close the connection and cursor."""
        self.redshift_connection.close()



if __name__ == "__main__":
    data_type = input("Enter the data type to load (e.g., 'Eligibility', 'Medical', 'Phamacy): ").strip().capitalize()
    file_path = input("Enter the file path (e.g., 'file_path.csv'): ").strip()
    database_name = input("Enter the Redshift database name: ").strip()
    stage = input("Enter the stage you want to import (e.g., '1' or '3'): ").strip()

    redshift_etl = RedshiftETL(
        host=os.getenv('DB_HOST'),
        port=int(os.getenv('DB_PORT')),
        database=database_name,
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    redshift_etl.connect()
    redshift_etl.load_stage_data(data_type, file_path, stage)
    redshift_etl.close_connection()

