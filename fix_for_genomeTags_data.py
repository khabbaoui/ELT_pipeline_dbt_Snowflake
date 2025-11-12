from dotenv import load_dotenv
load_dotenv()
import os
SF_USER = os.getenv("SF_USER")
SF_PWD = os.getenv("SF_PWD")
SF_ACCOUNT = os.getenv("SF_ACCOUNT")
SF_WAREHOUSE = os.getenv("SF_WAREHOUSE")
SF_DATABASE = os.getenv("SF_DATABASE")
SF_SCHEMA = os.getenv("SF_SCHEMA")
SF_ROLE = os.getenv("SF_ROLE")


import pandas as pd, snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
sf = snowflake.connector.connect(user=SF_USER, password=SF_PWD, account=SF_ACCOUNT, warehouse=SF_WAREHOUSE, database=SF_DATABASE, schema=SF_SCHEMA, role=SF_ROLE)
df = pd.read_csv('/home/khabbaoui-oth/Downloads/ml-20m/genome-tags.csv', dtype=str)
df.columns = [c.upper().replace('-', '_') for c in df.columns]
df['SOURCE_FILE'] = 'genome-tags.csv'
write_pandas(sf, df, 'RAW_GENOME_TAGS')
