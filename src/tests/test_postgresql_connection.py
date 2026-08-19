import os

import pytest
from dotenv import load_dotenv

load_dotenv()

try:
    import psycopg2
except ImportError as e:
    pytest.skip(f"psycopg2 is unavailable ({e})", allow_module_level=True)
if not os.getenv("DATABASE_URL"):
    pytest.skip("DATABASE_URL is not set; no database to connect to",
                allow_module_level=True)

# test_supabase.py
try:
    conn = psycopg2.connect(os.getenv("DATABASE_URL"))
    cursor = conn.cursor()
    cursor.execute("SELECT version();")
    record = cursor.fetchone()
    print(f"✅ 连接成功！\nPostgreSQL 版本：{record[0]}")
    conn.close()
except Exception as e:
    print(f"❌ 连接失败：{e}")
