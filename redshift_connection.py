# redshift_connection.py
import os
import sys
import redshift_connector
from dotenv import load_dotenv

load_dotenv()

class RedshiftConnection:
    def __init__(self, host=None, port=None, database=None, user=None, password=None):
        self.host = host or os.getenv('DB_HOST')
        self.port = port or int(os.getenv('DB_PORT'))
        self.database = database or os.getenv('DB_NAME')
        self.user = user or os.getenv('DB_USER')
        self.password = password or os.getenv('DB_PASSWORD')
        self.conn = None
        self.cursor = None
    
    def connect(self):
        """Establish the connection to Redshift."""
        try:
            self.conn = redshift_connector.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.user,
                password=self.password
            )
            self.conn.autocommit = True  # Enable autocommit mode
            self.cursor = self.conn.cursor()
            print("Connection successful!")
        except Exception as e:
            print(f"Error connecting to Redshift: {e}")
            sys.exit(1)

    def close(self):
        """Close the connection and cursor."""
        try:
            if self.cursor:
                self.cursor.close()
            if self.conn:
                self.conn.close()
            print("Connection closed.")
        except Exception as e:
            print(f"Error closing connection: {e}")
            sys.exit(1)
