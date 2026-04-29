
import pandas as pd

from transform.myprevisaoanalytics import previsao_analytics_sheets
from transform.myexplorecustanalytics import explore_cust_analytics_sheets

from getdata.get_parquet import get_parquet_process as getdata

from concurrent.futures import ThreadPoolExecutor, as_completed, ProcessPoolExecutor

# def tasks_old():

#     tasks = [("extrato_2025", "extract_cust_transform"), ("extrato_2025", "extract_saldo_transform"), ("extrato_2025", "extract_receb_transform")]

#     results = {}  # Ou use uma lista se preferir

#     with ProcessPoolExecutor(max_workers=3)  as executor:
#         #results = executor.map(tasks)
#         futures = {executor.submit(getdata, sheet_name, tab_name): tab_name for sheet_name, tab_name in tasks}
        
#         for future in as_completed(futures):
#             tab_name = futures[future]
#             try:
#                 df = future.result()
#                 results[tab_name] = df  # Salva o DataFrame com a chave do tab_name
#                 print(f"Processado: {tab_name}, shape: {df.shape}")
#             except Exception as e:
#                 print(f"Erro ao processar {tab_name}: {e}")

                                
#         executor.shutdown(wait=True)


def tasks_prev_saldo_analytics_sheets(ano):

    print('-->INICIANDO PROCESSAMENTO PREVISÃO SALDO ANALYTICS SHEETS', "\n")

    tasks = [("analytics_pulling_entrada",f"extract_receb_transform_{ano}"), 
            ("analytics_pushout_saida",f"extract_cust_transform_{ano}"), 
            ("analytics_stop_saldo",f"extract_saldo_transform_{ano}")]

    results = {}  # Ou use uma lista se preferir

    with ProcessPoolExecutor(max_workers=3)  as executor:
        #results = executor.map(tasks)
        futures = {executor.submit(getdata, tipo_docu, tab_name): tab_name for tipo_docu, tab_name in tasks}
        
        for future in as_completed(futures):
            tab_name = futures[future]
            try:
                df = future.result()
                results[tab_name] = df  # Salva o DataFrame com a chave do tab_name
                print(f"Processado: {tab_name}, shape: {df.shape}")
            except Exception as e:
                print(f"Erro ao processar {tab_name}: {e}")

                                
        executor.shutdown(wait=True)
    

    # Agora você pode acessar cada DataFrame pelo nome da aba:
    dfc = results.get(f"extract_cust_transform_{ano}")
    dfs = results.get(f"extract_saldo_transform_{ano}")
    dfr = results.get(f"extract_receb_transform_{ano}")

    # TRASNFORMAÇÃO DEBITO - CUSTO
    previsao_analytics_sheets(ano, dfs, dfc, dfr)


def tasks_explore_cust_analytics_sheets(ano):

    print('-->INICIANDO PROCESSAMENTO EXPLORE CUST ANALYTICS SHEETS', "\n")

    dfc = pd.DataFrame()

    # Agora você pode acessar cada DataFrame pelo nome da aba:
    dfc = getdata("analytics_pushout_saida",f"extract_cust_transform_{ano}")

    # TRASNFORMAÇÃO DEBITO - CUSTO
    explore_cust_analytics_sheets(ano, dfc)

    # 

    # with ThreadPoolExecutor(max_workers=2)  as executor:
    #     task1=[calculate_analytics_sheets(dfs, dfc, dfr), extract_analytics_sheets(dfc)]
    #     results = executor.map(tasks)