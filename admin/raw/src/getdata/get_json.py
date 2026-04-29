import boto3
import json


def get_json_silver(json_file: str = None, tipo_docu: str = None) -> dict:

    """
    Lê um arquivo JSON diretamente do S3 e retorna como dict.

    Exemplo de chamada:
      get_json_silver(json_file="meu_arquivo", tipo_docu="file")

    Requisitos:
      pip install boto3
      Credenciais AWS pelo ambiente (AWS_* vars) ou role da instância/task.
    """

    bucket = "medalion-cust"
    key = f"silver/{tipo_docu}/{json_file}.json"

    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=bucket, Key=key)
    data = json.loads(response["Body"].read().decode("utf-8"))

    print(f"JSON carregado de s3://{bucket}/{key}", "\n")

    return data
