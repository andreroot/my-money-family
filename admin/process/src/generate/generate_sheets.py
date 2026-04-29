
import gspread
from gspread_dataframe import set_with_dataframe, get_as_dataframe

# Autenticação
from credencial.credencial_gcp import my_credencial
import os

def connect():
    gc = gspread.service_account(filename=os.environ["GOOGLE_APPLICATION_CREDENTIALS"])

    return gc
    
def generate_analytics_sheets(df, sheets="resumo financeiro", tab="previsao_plano_financeiro"):
    # Abra a planilha pelo nome
    sh = connect().open(sheets)

    worksheet = sh.worksheet(tab)  # ou sh.worksheet("NomeDaAba")
    worksheet.clear() # Limpa a aba antes de escrever

    # Escreva no Google Sheets
    set_with_dataframe(worksheet, df)

    print(f"TOTAL DE LINHAS GERADAS NO SHEETS: {len(df)}", "\n")


def generate_analytics_sheets_param(df, sheets="resumo financeiro", tab="custo_extract_all"):
    # Abra a planilha pelo nome
    sh = connect().open(sheets)

    worksheet = sh.worksheet(tab)  # ou sh.worksheet("NomeDaAba")
    worksheet.clear() # Limpa a aba antes de escrever

    # Escreva no Google Sheets
    set_with_dataframe(worksheet, df)

    print(f"TOTAL DE LINHAS GERADAS NO SHEETS: {len(df)}", "\n")

