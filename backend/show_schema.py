import os, psycopg
from dotenv import load_dotenv
load_dotenv()
conn = psycopg.connect(os.getenv("DATABASE_URL"))
rows = conn.execute("""SELECT table_name, string_agg(column_name, ', ' ORDER BY ordinal_position)
    FROM information_schema.columns WHERE table_schema='public' GROUP BY table_name ORDER BY 1""")
for name, cols in rows:
    print(f"{name}: {cols}")