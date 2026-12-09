import os, psycopg
from dotenv import load_dotenv
load_dotenv() 
c = psycopg.connect(host='localhost', 
                    port=5433,
                    user=os.environ['POSTGRES_USER'], password=os.environ['POSTGRES_PASSWORD'], 
                    dbname=os.environ['POSTGRES_DB']
                    )
print(c.execute('select current_user, current_database()').fetchone())