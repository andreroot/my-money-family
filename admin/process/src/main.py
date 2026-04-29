import os
import sys
import time
import datetime

from generate.genanalytics import tasks_prev_saldo_analytics_sheets, tasks_explore_cust_analytics_sheets
    
if __name__=='__main__':

    ano = sys.argv[1]

    msg = f" Analytics - Gerar Analíticos - Ano: {ano} "

    print(datetime.datetime.now(),f"{msg.upper()}\n")

    tasks_prev_saldo_analytics_sheets(ano)

    tasks_explore_cust_analytics_sheets(ano)