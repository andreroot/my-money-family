#!/bin/bash
# Script para unir múltiplos arquivos XLSX de crédito (a partir da linha 14, colunas B:J)
# em um único CSV e fazer upload no S3

ANO=$1
echo "Ano recebido: $ANO"

ANO=$1
TIPO_CRED=$2
echo "Ano recebido: $ANO"
echo "Tipo: $TIPO_CRED"

# Caminhos S3
S3_BUCKET="s3://medalion-cust/raw"
S3_BUCKET_BRONZE="s3://medalion-cust/bronze"

# Nome do CSV de saída
CSV_SAIDA="./output/credito_${TIPO_CRED}_${ANO}.csv"

# Garante que o arquivo de saída esteja vazio antes de começar
rm -f "$CSV_SAIDA"
> "$CSV_SAIDA"

# Baixa arquivos XLSX do S3
echo "Baixando arquivos XLSX do S3..."
aws s3 cp "$S3_BUCKET/original/" "./output/" --recursive --exclude "*" --include "credito_${TIPO_CRED}_${ANO}*.xlsx"
sleep 5

FIRST=true

# Loop pelos arquivos XLSX baixados
for file in ./output/credito_${TIPO_CRED}_${ANO}*.xlsx; do

  if [[ -f "$file" ]]; then
    echo "Processando: $file"

    # Extrai a data base do nome do arquivo (ex: credito_tipo_2026_07.xlsx -> 01/07/2026)
    data_base=$(echo "$file" | grep -oP '\d{4}_\d{2}' | awk -F'_' '{printf "01/%s/%s", $2, $1}') || true
    if [ -z "$data_base" ]; then
      data_base="01/01/$ANO"
    fi

    # Python lê o XLS, para na primeira linha vazia, e empilha no CSV final
    python3 -c "
import pandas as pd
import os

file_xls = '$file'
csv_saida = '$CSV_SAIDA'
data_base = '$data_base'
first = $( [ "$FIRST" = true ] && echo 'True' || echo 'False' )

# Lê XLSX: header na linha 14 (index 13), colunas B a J
df = pd.read_excel(
    file_xls,
    header=13,
    usecols='B:J',
    engine='openpyxl'
)

# Renomeia colunas
df.columns = ['data', 'lançamento', 'parcelamento', 'valor', 'vazio', 'titularidade', 'nome', 'tipo_cartao', 'numero_cartao']

# Remove coluna vazia (entre valor e titularidade)
df = df.drop(columns=['vazio'], errors='ignore')

# Para na primeira linha totalmente vazia
idx_parada = None
for i, row in df.iterrows():
    if row.isna().all():
        idx_parada = i
        break

if idx_parada is not None:
    df = df.iloc[:idx_parada]

# Remove eventuais linhas vazias residuais
df = df.dropna(how='all')

# Adiciona colunas extras
df['nome_arquivo'] = os.path.basename(file_xls)
df['data_base'] = data_base

# Salva: com header apenas no primeiro arquivo, append nos demais
if first:
    df.to_csv(csv_saida, sep=';', index=False, encoding='utf-8', quotechar='\"', mode='w')
else:
    df.to_csv(csv_saida, sep=';', index=False, encoding='utf-8', quotechar='\"', mode='a', header=False)

print(f'  -> {len(df)} linhas extraídas de {os.path.basename(file_xls)}')
"

    FIRST=false
  fi
done

echo ""
echo "CSV final gerado: $CSV_SAIDA"
echo "Total de linhas: $(( $(wc -l < "$CSV_SAIDA") - 1 ))"

# Sync para S3 (atualiza apenas o que mudou)
echo "Sync para S3..."
aws s3 sync "./output/" "$S3_BUCKET_BRONZE/" --exclude "*" --include "credito_${TIPO_CRED}_${ANO}.csv"

echo "Conversão finalizada. Arquivo sincronizado: $S3_BUCKET_BRONZE/credito_${TIPO_CRED}_${ANO}.csv"
