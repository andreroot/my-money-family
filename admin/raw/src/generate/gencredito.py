import pandas as pd
import os
import sys
import datetime as dt    

# csv gerado local ./output
from getdata.get_csv import read_csv_credito
from getdata.get_parquet import get_parquet_silver

# model
from model.modelcred import model_data as model_data_cred

#gerar parquet apartir do csv
from generate.generate_parquet import generate_parquet_credito
from generate.generate_sheets import generate_analytics_sheets



class Generate:
    
    def __init__(self):
        pass

    def main_credito(self, ano, flag_unir):

        # generate
        dfc = pd.DataFrame()

        # leitura via csv baixado do s3
        dfc = read_csv_credito(ano, flag_unir)
        
        # leitura via parquet gerado historico
        # dfc = get_parquet_silver(f'credito_{ano}','credito')

        print(dfc.columns)

        print("--> GERAR PARQUET AWS RAW", "\n")
        generate_parquet_credito(dfc,ano)

        print("--> GERAR SHEETS GOOGLE RAW", "\n")
        generate_analytics_sheets(dfc, ano, "credito")

        # pydantic que define o schema, novas colunas incluir no model
        dfc = model_data_cred(dfc)

        now = dt.datetime.now()
        dt_process = dt.datetime.fromtimestamp(dt.datetime.timestamp(now))

        dfc["process_time"] = dt_process #.strftime("%Y-%m-%d %H:%M:%S.%f %z")



        return dfc