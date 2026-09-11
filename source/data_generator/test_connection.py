from db import get_connection


def test_database_connection():

    with get_connection() as conn:

        with conn.cursor() as cur:

            cur.execute("""
                SELECT
                    current_database(),
                    current_user,
                    version();
            """)

            result = cur.fetchone()

            print("Database connection successful.")
            print(f"Database: {result[0]}")
            print(f"User: {result[1]}")
            print(f"Version: {result[2]}")


if __name__ == "__main__":
    test_database_connection()