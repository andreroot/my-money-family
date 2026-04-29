import pandas as pd
import os
import datetime as dt  
import re  

# sheets
import gspread
from gspread_dataframe import get_as_dataframe



def connect():
    # os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = './.ssh/my-chave-gcp-devsamelo2.json'
    gc = gspread.service_account(filename=os.environ["GOOGLE_APPLICATION_CREDENTIALS"])

    return gc

def get_sheets_process(sheet_name: str = None, tab_name: str = None) -> pd.DataFrame:
    
    # Abra a planilha pelo nome
    sh = connect().open(sheet_name)

    worksheet = sh.worksheet(tab_name)  # ou sh.worksheet("NomeDaAba") worksheet = sh.sheet1

    df = get_as_dataframe(worksheet, evaluate_formulas=True)

    # Limpa colunas vazias e linhas completamente vazias
    # df.dropna(how='all', inplace=True)
    # df.dropna(axis=1, how='all', inplace=True)

    print(f"TOTAL DE LINHAS (SHEETS): {len(df)} / SHEET: {sheet_name}", "\n")
    
    return df

# def extract_data_from_sheets(sheet_name="extrato_2025", tab_name="extract_cust_transform"):
 
#     # Abra a planilha pelo nome
#     sh = connect().open(sheet_name)

#     worksheet = sh.worksheet(tab_name)  # ou sh.worksheet("NomeDaAba")

#     # Lê os dados como DataFrame
#     df = get_as_dataframe(worksheet, evaluate_formulas=True)

#     print(f"TOTAL DE LINHAS EXTRACT: {len(df)} / FILE: {tab_name}", "\n")

#     return df