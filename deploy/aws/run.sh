#!/usr/bin/env bash
# deploy/aws/run.sh BINARY [ARGS...]: run one of the image's binaries as a
# one-off Fargate task inside the VPC (loadgen, verify, jq), wait for it,
# print its logs and exit with its exit code.
#
#   deploy/aws/run.sh loadgen -addr dns:///server.jq.local:7070 -queue default -run aws-1 -count 300000
set -euo pipefail
cd "$(dirname "$0")/../.."
CLUSTER=${CLUSTER:-jobqueue}
TF="terraform -chdir=deploy/terraform/runtime"
SUBNETS=$($TF output -raw subnets)
SG=$($TF output -raw security_group)

overrides=$(python3 -c '
import json, sys
print(json.dumps({"containerOverrides": [{"name": "tools", "command": ["/usr/local/bin/" + sys.argv[1]] + sys.argv[2:]}]}))' "$@")

task=$(aws ecs run-task --cluster "$CLUSTER" --launch-type FARGATE --task-definition jobqueue-tools \
  --network-configuration "awsvpcConfiguration={subnets=[$SUBNETS],securityGroups=[$SG],assignPublicIp=ENABLED}" \
  --overrides "$overrides" --query 'tasks[0].taskArn' --output text)
id=${task##*/}
echo "[$(date +%H:%M:%S)] started $1 as task $id" >&2

until [ "$(aws ecs describe-tasks --cluster "$CLUSTER" --tasks "$task" --query 'tasks[0].lastStatus' --output text)" = STOPPED ]; do
  sleep 5
done

aws logs get-log-events --log-group-name /ecs/jobqueue --log-stream-name "ecs/tools/$id" \
  --start-from-head --query 'events[].message' --output text | tr '\t' '\n'
code=$(aws ecs describe-tasks --cluster "$CLUSTER" --tasks "$task" --query 'tasks[0].containers[0].exitCode' --output text)
echo "[$(date +%H:%M:%S)] $1 exited $code" >&2
[ "$code" = 0 ]
