#!/usr/bin/env bash
set -euo pipefail

# Demo-grade end-to-end deployment for this repository.
# It creates AWS resources, deploys code, runs ingestion, runs ETL orchestration,
# and prints verification commands.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if command -v aws >/dev/null 2>&1; then
  AWS_BIN="$(command -v aws)"
elif [[ -x "$HOME/.local/bin/aws" ]]; then
  AWS_BIN="$HOME/.local/bin/aws"
else
  echo "ERROR: aws CLI not found. Install it first." >&2
  exit 1
fi

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: missing command '$1'" >&2
    exit 1
  fi
}

require_cmd zip

log() {
  printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"
}

if [[ -z "${WAQI_API_TOKEN:-}" ]]; then
  echo "ERROR: WAQI_API_TOKEN is required." >&2
  echo "Example: export WAQI_API_TOKEN='your-token-here'" >&2
  exit 1
fi

REGION="${AWS_REGION:-ap-southeast-2}"
WAQI_CITIES="${WAQI_CITIES:-ha-noi,ho-chi-minh-city,da-nang,gia-lai,cao-bang}"
PREFIX="${PREFIX:-aqp}"
RUN_ID="${RUN_ID:-$(date +%y%m%d%H%M%S)}"

ACCOUNT_ID="$("$AWS_BIN" sts get-caller-identity --query Account --output text)"
SHORT_ACCOUNT="${ACCOUNT_ID:0:6}"
BASE="${PREFIX}-${SHORT_ACCOUNT}-${RUN_ID}"

BRONZE_BUCKET="${BASE}-bronze"
SILVER_BUCKET="${BASE}-silver"
GOLD_BUCKET="${BASE}-gold"
ATHENA_BUCKET="${BASE}-athena"

GLUE_DB_BRONZE="glue-pipeline-bronze-${RUN_ID}"
GLUE_DB_SILVER="glue-pipeline-silver-${RUN_ID}"
GLUE_DB_GOLD="glue-pipeline-gold-${RUN_ID}"

SNS_TOPIC_NAME="data-pipeline-alerts-${RUN_ID}"
LAMBDA_ROLE_NAME="aqp-lambda-role-${RUN_ID}"
GLUE_ROLE_NAME="aqp-glue-role-${RUN_ID}"
STEP_ROLE_NAME="aqp-step-role-${RUN_ID}"

LAMBDA_INGEST_NAME="lambda-waqi-ingestion-${RUN_ID}"
LAMBDA_DQ_NAME="dq-check-silver-${RUN_ID}"

CRAWLER_NAME="api-raw-crawler-${RUN_ID}"

JOB_API_NAME="bronze-to-silver-statistics-api-${RUN_ID}"
JOB_CSV_NAME="bronze-to-silver-statistics-csv-${RUN_ID}"
JOB_GOLD_NAME="silver-to-gold-analytics-${RUN_ID}"

STATE_MACHINE_NAME="aq-pipeline-${RUN_ID}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

ensure_bucket() {
  local bucket="$1"
  if "$AWS_BIN" s3api head-bucket --bucket "$bucket" >/dev/null 2>&1; then
    log "Bucket exists: $bucket"
    return
  fi

  if [[ "$REGION" == "us-east-1" ]]; then
    "$AWS_BIN" s3api create-bucket --bucket "$bucket" >/dev/null
  else
    "$AWS_BIN" s3api create-bucket \
      --bucket "$bucket" \
      --region "$REGION" \
      --create-bucket-configuration "LocationConstraint=$REGION" >/dev/null
  fi
  log "Created bucket: $bucket"
}

ensure_role() {
  local role_name="$1"
  local trust_file="$2"

  if "$AWS_BIN" iam get-role --role-name "$role_name" >/dev/null 2>&1; then
    "$AWS_BIN" iam get-role --role-name "$role_name" --query 'Role.Arn' --output text
    return
  fi

  "$AWS_BIN" iam create-role \
    --role-name "$role_name" \
    --assume-role-policy-document "file://$trust_file" >/dev/null
  sleep 10
  "$AWS_BIN" iam get-role --role-name "$role_name" --query 'Role.Arn' --output text
}

create_or_update_lambda() {
  local fn_name="$1"
  local zip_path="$2"
  local handler="$3"
  local role_arn="$4"
  local timeout_sec="$5"
  local memory_mb="$6"
  local env_json="$7"

  if "$AWS_BIN" lambda get-function --function-name "$fn_name" >/dev/null 2>&1; then
    "$AWS_BIN" lambda update-function-code \
      --function-name "$fn_name" \
      --zip-file "fileb://$zip_path" >/dev/null

    "$AWS_BIN" lambda update-function-configuration \
      --function-name "$fn_name" \
      --runtime python3.12 \
      --role "$role_arn" \
      --handler "$handler" \
      --timeout "$timeout_sec" \
      --memory-size "$memory_mb" \
      --environment "$env_json" >/dev/null
    log "Updated Lambda: $fn_name"
    return
  fi

  "$AWS_BIN" lambda create-function \
    --function-name "$fn_name" \
    --runtime python3.12 \
    --role "$role_arn" \
    --handler "$handler" \
    --zip-file "fileb://$zip_path" \
    --timeout "$timeout_sec" \
    --memory-size "$memory_mb" \
    --environment "$env_json" >/dev/null
  log "Created Lambda: $fn_name"
}

ensure_glue_db() {
  local db_name="$1"
  if "$AWS_BIN" glue get-database --name "$db_name" >/dev/null 2>&1; then
    log "Glue DB exists: $db_name"
    return
  fi
  "$AWS_BIN" glue create-database --database-input "{\"Name\":\"$db_name\"}" >/dev/null
  log "Created Glue DB: $db_name"
}

create_or_update_glue_job() {
  local job_name="$1"
  local role_arn="$2"
  local script_s3="$3"
  local default_args_file="$4"

  if "$AWS_BIN" glue get-job --job-name "$job_name" >/dev/null 2>&1; then
    "$AWS_BIN" glue update-job \
      --job-name "$job_name" \
      --job-update "{
        \"Role\": \"$role_arn\",
        \"Command\": {\"Name\":\"glueetl\",\"ScriptLocation\":\"$script_s3\",\"PythonVersion\":\"3\"},
        \"GlueVersion\":\"4.0\",
        \"WorkerType\":\"G.1X\",
        \"NumberOfWorkers\":2,
        \"DefaultArguments\": $(cat "$default_args_file")
      }" >/dev/null
    log "Updated Glue job: $job_name"
    return
  fi

  "$AWS_BIN" glue create-job \
    --name "$job_name" \
    --role "$role_arn" \
    --command "Name=glueetl,ScriptLocation=$script_s3,PythonVersion=3" \
    --glue-version "4.0" \
    --worker-type "G.1X" \
    --number-of-workers 2 \
    --default-arguments "file://$default_args_file" >/dev/null
  log "Created Glue job: $job_name"
}

wait_for_crawler() {
  local crawler_name="$1"
  local attempts=60
  local i=1
  while (( i <= attempts )); do
    local state
    state="$("$AWS_BIN" glue get-crawler --name "$crawler_name" --query 'Crawler.State' --output text)"
    if [[ "$state" == "READY" ]]; then
      log "Crawler READY: $crawler_name"
      return
    fi
    sleep 10
    ((i++))
  done
  echo "ERROR: crawler did not become READY in time: $crawler_name" >&2
  exit 1
}

wait_for_stepfn() {
  local execution_arn="$1"
  local attempts=120
  local i=1
  while (( i <= attempts )); do
    local status
    status="$("$AWS_BIN" stepfunctions describe-execution --execution-arn "$execution_arn" --query 'status' --output text)"
    case "$status" in
      RUNNING)
        sleep 15
        ;;
      SUCCEEDED)
        log "State machine execution SUCCEEDED"
        return
        ;;
      *)
        echo "ERROR: state machine execution ended with status: $status" >&2
        "$AWS_BIN" stepfunctions describe-execution --execution-arn "$execution_arn"
        exit 1
        ;;
    esac
    ((i++))
  done
  echo "ERROR: state machine execution timed out: $execution_arn" >&2
  exit 1
}

log "Using AWS CLI: $AWS_BIN"
log "AWS account: $ACCOUNT_ID"
log "Region: $REGION"
log "Run ID: $RUN_ID"

log "Creating S3 buckets..."
ensure_bucket "$BRONZE_BUCKET"
ensure_bucket "$SILVER_BUCKET"
ensure_bucket "$GOLD_BUCKET"
ensure_bucket "$ATHENA_BUCKET"

log "Creating SNS topic..."
SNS_TOPIC_ARN="$("$AWS_BIN" sns create-topic --name "$SNS_TOPIC_NAME" --query 'TopicArn' --output text)"

cat > "$TMP_DIR/trust-lambda.json" <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "lambda.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
JSON

cat > "$TMP_DIR/trust-glue.json" <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "glue.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
JSON

cat > "$TMP_DIR/trust-stepfn.json" <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "states.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
JSON

log "Creating IAM roles..."
LAMBDA_ROLE_ARN="$(ensure_role "$LAMBDA_ROLE_NAME" "$TMP_DIR/trust-lambda.json")"
GLUE_ROLE_ARN="$(ensure_role "$GLUE_ROLE_NAME" "$TMP_DIR/trust-glue.json")"
STEP_ROLE_ARN="$(ensure_role "$STEP_ROLE_NAME" "$TMP_DIR/trust-stepfn.json")"

log "Attaching managed policies (demo scope)..."
"$AWS_BIN" iam attach-role-policy --role-name "$LAMBDA_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
"$AWS_BIN" iam attach-role-policy --role-name "$LAMBDA_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/AmazonS3FullAccess
"$AWS_BIN" iam attach-role-policy --role-name "$LAMBDA_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/AmazonSNSFullAccess
"$AWS_BIN" iam attach-role-policy --role-name "$LAMBDA_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/AmazonAthenaFullAccess
"$AWS_BIN" iam attach-role-policy --role-name "$LAMBDA_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/AWSGlueConsoleFullAccess

"$AWS_BIN" iam attach-role-policy --role-name "$GLUE_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
"$AWS_BIN" iam attach-role-policy --role-name "$GLUE_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/AmazonS3FullAccess
"$AWS_BIN" iam attach-role-policy --role-name "$GLUE_ROLE_NAME" --policy-arn arn:aws:iam::aws:policy/AmazonSNSFullAccess

cat > "$TMP_DIR/step-inline-policy.json" <<JSON
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "glue:StartJobRun",
        "glue:GetJobRun",
        "glue:GetJobRuns",
        "glue:BatchStopJobRun"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "lambda:InvokeFunction"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "sns:Publish"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "events:PutRule",
        "events:PutTargets",
        "events:DescribeRule",
        "events:DeleteRule",
        "events:RemoveTargets"
      ],
      "Resource": "arn:aws:events:${REGION}:${ACCOUNT_ID}:rule/StepFunctionsGetEventsForGlueJobsRule"
    }
  ]
}
JSON

"$AWS_BIN" iam put-role-policy \
  --role-name "$STEP_ROLE_NAME" \
  --policy-name "step-inline-${RUN_ID}" \
  --policy-document "file://$TMP_DIR/step-inline-policy.json"

sleep 20

log "Packaging Lambda functions..."
(
  cd "$ROOT_DIR/lamdas/air-quality-api-ingestion"
  zip -q "$TMP_DIR/ingest.zip" lamda_function.py
)
(
  cd "$ROOT_DIR/lamdas/quality_data"
  zip -q "$TMP_DIR/dq.zip" lamda_function.py
)

INGEST_ENV="$(cat <<JSON
{"Variables":{
  "WAQI_API_TOKEN":"${WAQI_API_TOKEN}",
  "S3_BUCKET_BRONZE":"${BRONZE_BUCKET}",
  "SNS_ALERT_TOPIC_ARN":"${SNS_TOPIC_ARN}",
  "WAQI_CITIES":"${WAQI_CITIES}"
}}
JSON
)"

DQ_ENV="$(cat <<JSON
{"Variables":{
  "ATHENA_DATABASE":"${GLUE_DB_SILVER}",
  "ATHENA_OUTPUT_LOCATION":"s3://${ATHENA_BUCKET}/athena-results/",
  "SNS_ALERT_TOPIC_ARN":"${SNS_TOPIC_ARN}",
  "DQ_MIN_ROW_COUNT":"1",
  "DQ_MAX_NULL_PERCENT":"20.0",
  "DQ_FRESHNESS_HOURS":"72",
  "DQ_SAMPLE_ROWS":"1000"
}}
JSON
)"

log "Deploying Lambda functions..."
create_or_update_lambda "$LAMBDA_INGEST_NAME" "$TMP_DIR/ingest.zip" "lamda_function.lambda_handler" "$LAMBDA_ROLE_ARN" 120 256 "$INGEST_ENV"
create_or_update_lambda "$LAMBDA_DQ_NAME" "$TMP_DIR/dq.zip" "lamda_function.lambda_handler" "$LAMBDA_ROLE_ARN" 300 512 "$DQ_ENV"

log "Creating Glue databases..."
ensure_glue_db "$GLUE_DB_BRONZE"
ensure_glue_db "$GLUE_DB_SILVER"
ensure_glue_db "$GLUE_DB_GOLD"

log "Uploading Glue scripts and CSV seed..."
"$AWS_BIN" s3 cp "$ROOT_DIR/glue_jobs/bronze_to_silver_statistics/bronze_to_silver_statistics_api.py" "s3://${BRONZE_BUCKET}/scripts/bronze_to_silver_statistics_api.py" >/dev/null
"$AWS_BIN" s3 cp "$ROOT_DIR/glue_jobs/bronze_to_silver_statistics/bronze_to_silver_statistics_csv.py" "s3://${BRONZE_BUCKET}/scripts/bronze_to_silver_statistics_csv.py" >/dev/null
"$AWS_BIN" s3 cp "$ROOT_DIR/glue_jobs/silver_to_gold_analytics.py" "s3://${BRONZE_BUCKET}/scripts/silver_to_gold_analytics.py" >/dev/null
"$AWS_BIN" s3 cp "$ROOT_DIR/raw_data_csv/historical_air_quality_2021_en.csv" "s3://${BRONZE_BUCKET}/historical_csv/historical_air_quality_2021_en.csv" >/dev/null

cat > "$TMP_DIR/default-args-api.json" <<JSON
{
  "--job-language": "python",
  "--enable-continuous-cloudwatch-log": "true",
  "--enable-metrics": "true",
  "--bronze_database": "${GLUE_DB_BRONZE}",
  "--bronze_table": "api_raw",
  "--silver_bucket": "${SILVER_BUCKET}",
  "--silver_database": "${GLUE_DB_SILVER}",
  "--stale_hours": "72",
  "--sns_topic_arn": "${SNS_TOPIC_ARN}"
}
JSON

cat > "$TMP_DIR/default-args-csv.json" <<JSON
{
  "--job-language": "python",
  "--enable-continuous-cloudwatch-log": "true",
  "--enable-metrics": "true",
  "--silver_bucket": "${SILVER_BUCKET}",
  "--bronze_bucket": "${BRONZE_BUCKET}",
  "--bronze_database": "${GLUE_DB_BRONZE}",
  "--bronze_table": "historical_air_quality_2021",
  "--silver_database": "${GLUE_DB_SILVER}",
  "--sns_topic_arn": "${SNS_TOPIC_ARN}"
}
JSON

cat > "$TMP_DIR/default-args-gold.json" <<JSON
{
  "--job-language": "python",
  "--enable-continuous-cloudwatch-log": "true",
  "--enable-metrics": "true",
  "--silver_database": "${GLUE_DB_SILVER}",
  "--gold_bucket": "${GOLD_BUCKET}",
  "--gold_database": "${GLUE_DB_GOLD}"
}
JSON

log "Creating Glue jobs..."
create_or_update_glue_job "$JOB_API_NAME" "$GLUE_ROLE_ARN" "s3://${BRONZE_BUCKET}/scripts/bronze_to_silver_statistics_api.py" "$TMP_DIR/default-args-api.json"
create_or_update_glue_job "$JOB_CSV_NAME" "$GLUE_ROLE_ARN" "s3://${BRONZE_BUCKET}/scripts/bronze_to_silver_statistics_csv.py" "$TMP_DIR/default-args-csv.json"
create_or_update_glue_job "$JOB_GOLD_NAME" "$GLUE_ROLE_ARN" "s3://${BRONZE_BUCKET}/scripts/silver_to_gold_analytics.py" "$TMP_DIR/default-args-gold.json"

log "Creating Glue crawler for Bronze API JSON..."
if "$AWS_BIN" glue get-crawler --name "$CRAWLER_NAME" >/dev/null 2>&1; then
  log "Crawler exists: $CRAWLER_NAME"
else
  cat > "$TMP_DIR/crawler.json" <<JSON
{
  "Name": "${CRAWLER_NAME}",
  "Role": "${GLUE_ROLE_ARN}",
  "DatabaseName": "${GLUE_DB_BRONZE}",
  "Targets": {
    "S3Targets": [
      {
        "Path": "s3://${BRONZE_BUCKET}/api_raw/"
      },
      {
        "Path": "s3://${BRONZE_BUCKET}/historical_csv/"
      }
    ]
  },
  "SchemaChangePolicy": {
    "UpdateBehavior": "UPDATE_IN_DATABASE",
    "DeleteBehavior": "DEPRECATE_IN_DATABASE"
  }
}
JSON
  "$AWS_BIN" glue create-crawler --cli-input-json "file://$TMP_DIR/crawler.json" >/dev/null
fi

log "Running ingestion Lambda once to generate Bronze API data..."
"$AWS_BIN" lambda invoke --function-name "$LAMBDA_INGEST_NAME" "$TMP_DIR/ingest-response.json" >/dev/null

log "Running crawler..."
"$AWS_BIN" glue start-crawler --name "$CRAWLER_NAME" >/dev/null
wait_for_crawler "$CRAWLER_NAME"

log "Running one-time CSV Bronze->Silver job..."
CSV_RUN_ID="$("$AWS_BIN" glue start-job-run --job-name "$JOB_CSV_NAME" --query 'JobRunId' --output text)"
log "CSV job run id: $CSV_RUN_ID"

log "Building Step Functions definition..."
LAMBDA_DQ_ARN="$("$AWS_BIN" lambda get-function --function-name "$LAMBDA_DQ_NAME" --query 'Configuration.FunctionArn' --output text)"

cat > "$TMP_DIR/state-machine.json" <<JSON
{
  "Comment": "Air Quality Pipeline: Bronze API -> Silver -> DQ -> Gold -> SNS",
  "StartAt": "Run Bronze API to Silver",
  "States": {
    "Run Bronze API to Silver": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {
        "JobName": "${JOB_API_NAME}"
      },
      "ResultPath": "$.bronze_result",
      "Next": "Run DQ Check Silver",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "Notify Failure",
          "ResultPath": "$.error"
        }
      ]
    },
    "Run DQ Check Silver": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Parameters": {
        "FunctionName": "${LAMBDA_DQ_ARN}",
        "Payload": {}
      },
      "ResultSelector": {
        "quality_passed.$": "$.Payload.quality_passed",
        "checks_passed.$": "$.Payload.checks_passed",
        "checks_total.$": "$.Payload.checks_total"
      },
      "ResultPath": "$.dq_result",
      "Next": "DQ Passed?",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "Notify Failure",
          "ResultPath": "$.error"
        }
      ]
    },
    "DQ Passed?": {
      "Type": "Choice",
      "Choices": [
        {
          "Variable": "$.dq_result.quality_passed",
          "BooleanEquals": true,
          "Next": "Run Silver to Gold"
        }
      ],
      "Default": "Notify DQ Failure"
    },
    "Run Silver to Gold": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {
        "JobName": "${JOB_GOLD_NAME}"
      },
      "ResultPath": "$.gold_result",
      "Next": "Notify Success",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "Notify Failure",
          "ResultPath": "$.error"
        }
      ]
    },
    "Notify Success": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "${SNS_TOPIC_ARN}",
        "Subject": "[AQ Pipeline] Pipeline completed successfully",
        "Message.$": "States.Format('Pipeline ran successfully. DQ checks: {}/{}', $.dq_result.checks_passed, $.dq_result.checks_total)"
      },
      "Next": "Pipeline Complete"
    },
    "Notify DQ Failure": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "${SNS_TOPIC_ARN}",
        "Subject": "[AQ Pipeline] DQ check failed",
        "Message.$": "States.Format('DQ checks failed: {}/{}', $.dq_result.checks_passed, $.dq_result.checks_total)"
      },
      "Next": "Pipeline Failed"
    },
    "Notify Failure": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "${SNS_TOPIC_ARN}",
        "Subject": "[AQ Pipeline] Pipeline failed",
        "Message.$": "States.Format('Pipeline failed. Error: {}', $.error.Cause)"
      },
      "Next": "Pipeline Failed"
    },
    "Pipeline Complete": {
      "Type": "Succeed"
    },
    "Pipeline Failed": {
      "Type": "Fail",
      "Error": "PipelineFailed",
      "Cause": "Pipeline failed - check SNS and execution history"
    }
  }
}
JSON

log "Creating/updating Step Functions state machine..."
if "$AWS_BIN" stepfunctions list-state-machines --query "stateMachines[?name=='${STATE_MACHINE_NAME}'].stateMachineArn" --output text | grep -q 'arn:'; then
  STATE_MACHINE_ARN="$("$AWS_BIN" stepfunctions list-state-machines --query "stateMachines[?name=='${STATE_MACHINE_NAME}'].stateMachineArn" --output text)"
  "$AWS_BIN" stepfunctions update-state-machine \
    --state-machine-arn "$STATE_MACHINE_ARN" \
    --definition "file://$TMP_DIR/state-machine.json" \
    --role-arn "$STEP_ROLE_ARN" >/dev/null
else
  STATE_MACHINE_ARN="$("$AWS_BIN" stepfunctions create-state-machine \
    --name "$STATE_MACHINE_NAME" \
    --definition "file://$TMP_DIR/state-machine.json" \
    --role-arn "$STEP_ROLE_ARN" \
    --type STANDARD \
    --query 'stateMachineArn' --output text)"
fi

log "Starting state machine execution..."
EXEC_ARN="$("$AWS_BIN" stepfunctions start-execution \
  --state-machine-arn "$STATE_MACHINE_ARN" \
  --name "run-${RUN_ID}" \
  --input "{}" \
  --query 'executionArn' --output text)"
wait_for_stepfn "$EXEC_ARN"

cat > "$ROOT_DIR/deployment_output_${RUN_ID}.txt" <<EOF
RUN_ID=$RUN_ID
REGION=$REGION
ACCOUNT_ID=$ACCOUNT_ID

BRONZE_BUCKET=$BRONZE_BUCKET
SILVER_BUCKET=$SILVER_BUCKET
GOLD_BUCKET=$GOLD_BUCKET
ATHENA_BUCKET=$ATHENA_BUCKET

GLUE_DB_BRONZE=$GLUE_DB_BRONZE
GLUE_DB_SILVER=$GLUE_DB_SILVER
GLUE_DB_GOLD=$GLUE_DB_GOLD

JOB_API_NAME=$JOB_API_NAME
JOB_CSV_NAME=$JOB_CSV_NAME
JOB_GOLD_NAME=$JOB_GOLD_NAME

LAMBDA_INGEST_NAME=$LAMBDA_INGEST_NAME
LAMBDA_DQ_NAME=$LAMBDA_DQ_NAME
STATE_MACHINE_NAME=$STATE_MACHINE_NAME
STATE_MACHINE_ARN=$STATE_MACHINE_ARN
LAST_EXECUTION_ARN=$EXEC_ARN
SNS_TOPIC_ARN=$SNS_TOPIC_ARN
EOF

log "Deployment complete."
log "Output saved: $ROOT_DIR/deployment_output_${RUN_ID}.txt"
echo
echo "Verification commands:"
echo "1) aws s3 ls s3://${SILVER_BUCKET}/statistic/fact_aqi/ --recursive | head"
echo "2) aws s3 ls s3://${GOLD_BUCKET}/gold_aqi_daily_summary/ --recursive | head"
echo "3) aws stepfunctions describe-execution --execution-arn ${EXEC_ARN} --query status --output text"
