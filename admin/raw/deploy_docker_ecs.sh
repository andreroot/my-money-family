# aws ecr get-login-password --region us-east-1 \
#   | docker login --username AWS --password-stdin <AWS_ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com

# docker build -t meu-app .

# docker tag meu-app:latest <AWS_ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com/meu-app:latest

# docker push <AWS_ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com/meu-app:latest

# cp ~/.ssh/my-chave-gcp-devsamelo2.json my-chave-gcp-devsamelo2.json

# export GOOGLE_APPLICATION_CREDENTIALS=~/.ssh/my-chave-gcp-devsamelo2.json
# export OPENAI_API_KEY=

# docker image ls

# docker run -i -t <id image> /bin/bash

#!/bin/bash
set -e

echo "AWS | PROCESSO MEDALION VIA DOCKER - INÍCIO  🐋"

# ==== CONFIGURAÇÕES ====
AWS_REGION="us-east-1"
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REPO_NAME="raw-my-cust"
IMAGE_TAG="latest"

# ==== LOGIN NO ECR ====
echo "[1/4] Fazendo login no ECR..."
aws ecr get-login-password --region $AWS_REGION \
  | docker login --username AWS --password-stdin $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com

# ==== BUILD DA IMAGEM ====
echo "[2/4] Construindo imagem Docker..."
# docker build -t $REPO_NAME .
cd /home/andre/projeto/my-money-family/admin/raw

cp ~/.ssh/my-chave-gcp-devsamelo2.json my-chave-gcp-devsamelo2.json

docker compose build --no-cache

# ==== TAG ====
echo "[3/4] Criando tag para o ECR..."
# docker tag $REPO_NAME:$IMAGE_TAG $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$REPO_NAME:$IMAGE_TAG
docker tag raw-my-cust:$IMAGE_TAG $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/raw-my-cust:$IMAGE_TAG

# ==== CREATE REPOSITORY ====
# aws ecr create-repository --repository-name $REPO_NAME --region $AWS_REGION

# ==== PUSH /ATUALIZACAIO DE DOCKER IMAGE ====
echo "[4/4] Enviando imagem para o ECR..."
docker push $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$REPO_NAME:$IMAGE_TAG

echo "✅ Imagem enviada com sucesso para:"
echo "   $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$REPO_NAME:$IMAGE_TAG"


# ==== ATUALIZA FONTES NO S3 s3://medalion-cust/raw/original ====
echo "Atualizando arquivos no S3..."
# aws s3 cp "/mnt/c/Users/andre/Documents/github/my-money-family/admin/etl/excel/credito/2021" "s3://medalion-cust/raw/original/" --recursive --exclude "*" --include "credito_2021_*.xls"
# aws s3 cp "/mnt/c/Users/andre/Documents/github/my-money-family/admin/etl/excel/credito/2021" "s3://medalion-cust/raw/original/" --recursive --exclude "*" --include "credito_2021_*.xls"
# aws s3 cp "/mnt/c/Users/andre/Documents/github/my-money-family/admin/etl/excel/" "s3://medalion-cust/raw/original/" --recursive --exclude "*" --include "custo_*.xls"
# aws s3 cp "/mnt/c/Users/andre/Documents/github/my-money-family/admin/etl/excel/" "s3://medalion-cust/raw/original/" --recursive --exclude "*" --include "credito_uniclass_signature_*.csv"
# aws s3 cp "/mnt/c/Users/andre/Documents/github/my-money-family/admin/etl/excel/" "s3://medalion-cust/raw/original/" --recursive --exclude "*" --include "credito_uniclass_black_*.csv"

rm -rf /home/andre/projeto/my-money-family/admin/raw/my-chave-gcp-devsamelo2.json

# ==== EXECUTE PIPELINE ====
echo "Executando..."
curl -X POST "https://0cgzijkxda.execute-api.us-east-1.amazonaws.com/run?ano=2026&type_doc=debito" \
  -H "Content-Type: application/json" \
  -d '{"ano": "2026", "type_doc": "debito", "extension_file": "xls"}'

curl -X POST "https://0cgzijkxda.execute-api.us-east-1.amazonaws.com/run?ano=2026&type_doc=credito&type_cred=uniclass_signature" \
  -H "Content-Type: application/json" \
  -d '{"ano": "2026", "type_doc": "credito", "type_cred": "uniclass_signature",   "extension_file": "csv"}'

curl -X POST "https://0cgzijkxda.execute-api.us-east-1.amazonaws.com/run?ano=2026&type_doc=credito&type_cred=uniclass_black" \
  -H "Content-Type: application/json" \
  -d '{"ano": "2026", "type_doc": "credito", "type_cred": "uniclass_black",   "extension_file": "csv"}'