import ydb_dbapi as dbapi


def main() -> None:
    connection = dbapi.connect(
        host="localhost",
        port=2136,
        database="/local",
    )

    print(f"Existing tables: {connection.get_table_names()}")
    print(f"Existing views: {connection.get_view_names()}")
    with connection.cursor() as cursor:
        # Replace "default" with the name of an existing resource pool.
        cursor.execute("SELECT 1", pool_id="default")
        print(cursor.fetchall())

    connection.close()


if __name__ == "__main__":
    main()
