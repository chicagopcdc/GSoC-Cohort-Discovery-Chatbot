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


def test_connection():
    conn = None
    try:
        conn = psycopg2.connect(os.getenv("DATABASE_URL"))
        cursor = conn.cursor()
        cursor.execute("SELECT version();")
        record = cursor.fetchone()
        print(f"✅ 连接成功！\nPostgreSQL 版本：{record[0]}")
    except Exception as e:
        print(f"❌ 连接失败：{e}")
        raise
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    test_connection()
