import pandas as pd
import numpy as np #Calcular a previsão por regressão linear
import json
import boto3
import os
import mysql.connector

from pathlib import Path
from dotenv import load_dotenv
from io import StringIO #ler CSV sem precisar baixá-lo na máquina


BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")

s3 = boto3.client("s3")

SILVER = "bucket-silver/jira/chamados_jira.csv"
GOLD = "bucket-gold/jira/"

