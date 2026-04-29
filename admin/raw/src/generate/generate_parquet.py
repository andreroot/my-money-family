import pandas as pd
import boto3
import json

def generate_parquet_credito(df, ano):

    # df = pd.read_csv(f"./output/credito_{ano}.csv",
    #     sep=';',
    #     quotechar='"',
    #     encoding='utf-8',
    #     parse_dates=['data_base'],
    #     dayfirst=True,
    #     infer_datetime_format=True,
    #     keep_default_na=False
    #     )

    print(df.columns)

    # opcional: adiciona year/month para particionamento
    print(df)
    # opcional: adiciona year/month para particionamento
    df['year'] = df['data_base'].dt.year
    df['month'] = df['data_base'].dt.month

    # escreve particionado no S3
    df.to_parquet(
        f"s3://medalion-cust/silver/credito/credito_{ano}.parquet",
        engine="pyarrow",
        compression="snappy",
        index=False,
        # partition_cols=['year', 'month'],
        storage_options={}  # deixe vazio se AWS credentials estiverem no ambiente
    )


def generate_parquet_debito(df, ano):

    # df = pd.read_csv(f"./output/extrato_{ano}.csv",
    #     sep=',',
    #     encoding='utf-8',
    #     parse_dates=['data_base'],
    #     dayfirst=True,
    #     infer_datetime_format=True,
    #     keep_default_na=False
    #     )

    print(df.columns)

    # opcional: adiciona year/month para particionamento
    print(df)
    df['data_base'] = pd.to_datetime(df['data_base'], dayfirst=True, errors='coerce')
    df['year'] = df['data_base'].dt.year
    df['month'] = df['data_base'].dt.month

    # escreve particionado no S3
    df.to_parquet(
        f"s3://medalion-cust/silver/debito/extrato_{ano}.parquet",
        engine="pyarrow",
        compression="snappy",
        index=False,
        # partition_cols=['year', 'month'],
        storage_options={}  # deixe vazio se AWS credentials estiverem no ambiente
    )


def generate_parquet_analytics(df, tipo_analitico, file):

    # escreve particionado no S3
    df.to_parquet(
        f"s3://medalion-cust/silver/analytics_{tipo_analitico}/{file}.parquet",
        engine="pyarrow",
        compression="snappy",
        index=False,
        # partition_cols=['year', 'month'],
        storage_options={}  # deixe vazio se AWS credentials estiverem no ambiente
    )


def generate_parquet_categoria(df, file):

    print(df.columns)

    # opcional: adiciona year/month para particionamento
    print(df)
    # escreve particionado no S3
    df.to_parquet(
        f"s3://medalion-cust/silver/file/{file}.parquet",
        engine="pyarrow",
        compression="snappy",
        index=False,
        # partition_cols=['year', 'month'],
        storage_options={}  # deixe vazio se AWS credentials estiverem no ambiente
    )

def generate_json_categoria(data: dict, file: str):

    s3 = boto3.client("s3")

    bucket = "medalion-cust"
    key = f"silver/file/{file}.json"

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(data, ensure_ascii=False, indent=2),
        ContentType="application/json"
    )

    print(f"JSON gravado em s3://{bucket}/{key}")
