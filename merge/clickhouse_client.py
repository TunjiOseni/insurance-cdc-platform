from clickhouse_driver import Client
from datetime import datetime


def get_client():

    return Client(
        host="localhost",
        port=9000,
        database="insurance_dw",
        user="default",
        password="ok"
    )
