#!/usr/bin/env bash
set -euo pipefail

AWS_PROFILE="${AWS_PROFILE:-terraform}"
AWS_REGION="${AWS_REGION:-sa-east-1}"
FUNCTION_NAME="${FUNCTION_NAME:-editais-5rm-collector}"
ROLE_NAME="${ROLE_NAME:-editais-5rm-collector-role}"
RULE_NAME="${RULE_NAME:-editais-5rm-collector-6h}"
SYNC_TOKEN="${SYNC_TOKEN:?Defina a variavel SYNC_TOKEN antes de executar}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZIP_PATH="/tmp/${FUNCTION_NAME}.zip"

echo "==> Empacotando Lambda (${FUNCTION_NAME})..."
(cd "$SCRIPT_DIR" && zip -q -j "$ZIP_PATH" lambda_function.py)

echo "==> Garantindo IAM Role (${ROLE_NAME})..."
TRUST_POLICY='{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"Service": "lambda.amazonaws.com"},
    "Action": "sts:AssumeRole"
  }]
}'

if ! aws iam get-role --profile "$AWS_PROFILE" --role-name "$ROLE_NAME" >/dev/null 2>&1; then
  aws iam create-role \
    --profile "$AWS_PROFILE" \
    --role-name "$ROLE_NAME" \
    --assume-role-policy-document "$TRUST_POLICY" >/dev/null
  aws iam attach-role-policy \
    --profile "$AWS_PROFILE" \
    --role-name "$ROLE_NAME" \
    --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
  echo "Aguardando propagação da IAM Role (10s)..."
  sleep 10
fi

ROLE_ARN=$(aws iam get-role --profile "$AWS_PROFILE" --role-name "$ROLE_NAME" --query "Role.Arn" --output text)
echo "ROLE_ARN=${ROLE_ARN}"

ENV_JSON=$(cat <<JSON
{"Variables":{"SYNC_TOKEN":"${SYNC_TOKEN}","SYNC_URL":"https://editais.agendafresno.com.br/api/v1/sync","SYNC_SOURCE":"AWS Lambda sa-east-1 (Sao Paulo)"}}
JSON
)

echo "==> Implantando função Lambda em ${AWS_REGION} (ARM64)..."
if aws lambda get-function --profile "$AWS_PROFILE" --region "$AWS_REGION" --function-name "$FUNCTION_NAME" >/dev/null 2>&1; then
  aws lambda update-function-code \
    --profile "$AWS_PROFILE" \
    --region "$AWS_REGION" \
    --function-name "$FUNCTION_NAME" \
    --zip-file "fileb://${ZIP_PATH}" >/dev/null
  aws lambda wait function-updated --profile "$AWS_PROFILE" --region "$AWS_REGION" --function-name "$FUNCTION_NAME"
  aws lambda update-function-configuration \
    --profile "$AWS_PROFILE" \
    --region "$AWS_REGION" \
    --function-name "$FUNCTION_NAME" \
    --timeout 45 \
    --memory-size 128 \
    --environment "$ENV_JSON" >/dev/null
else
  aws lambda create-function \
    --profile "$AWS_PROFILE" \
    --region "$AWS_REGION" \
    --function-name "$FUNCTION_NAME" \
    --runtime python3.12 \
    --architectures arm64 \
    --role "$ROLE_ARN" \
    --handler lambda_function.lambda_handler \
    --timeout 45 \
    --memory-size 128 \
    --environment "$ENV_JSON" \
    --zip-file "fileb://${ZIP_PATH}" >/dev/null
fi

aws lambda wait function-active-v2 --profile "$AWS_PROFILE" --region "$AWS_REGION" --function-name "$FUNCTION_NAME"
aws lambda wait function-updated --profile "$AWS_PROFILE" --region "$AWS_REGION" --function-name "$FUNCTION_NAME"

LAMBDA_ARN=$(aws lambda get-function --profile "$AWS_PROFILE" --region "$AWS_REGION" --function-name "$FUNCTION_NAME" --query "Configuration.FunctionArn" --output text)
echo "LAMBDA_ARN=${LAMBDA_ARN}"

echo "==> Configurando agendamento EventBridge (rate(6 hours))..."
RULE_ARN=$(aws events put-rule \
  --profile "$AWS_PROFILE" \
  --region "$AWS_REGION" \
  --name "$RULE_NAME" \
  --schedule-expression "rate(6 hours)" \
  --state ENABLED \
  --description "Coleta a pagina de editais da 5a RM a cada 6 horas e envia para editais.agendafresno.com.br" \
  --query "RuleArn" --output text)

aws lambda add-permission \
  --profile "$AWS_PROFILE" \
  --region "$AWS_REGION" \
  --function-name "$FUNCTION_NAME" \
  --statement-id "${RULE_NAME}-invoke" \
  --action "lambda:InvokeFunction" \
  --principal "events.amazonaws.com" \
  --source-arn "$RULE_ARN" >/dev/null 2>&1 || true

aws events put-targets \
  --profile "$AWS_PROFILE" \
  --region "$AWS_REGION" \
  --rule "$RULE_NAME" \
  --targets "[{\"Id\":\"1\",\"Arn\":\"${LAMBDA_ARN}\"}]" >/dev/null

rm -f "$ZIP_PATH"
echo "==> Deploy concluído! Testando invocação ao vivo..."
aws lambda invoke \
  --profile "$AWS_PROFILE" \
  --region "$AWS_REGION" \
  --function-name "$FUNCTION_NAME" \
  /tmp/${FUNCTION_NAME}-resp.json >/dev/null

cat "/tmp/${FUNCTION_NAME}-resp.json"
echo ""
rm -f "/tmp/${FUNCTION_NAME}-resp.json"
