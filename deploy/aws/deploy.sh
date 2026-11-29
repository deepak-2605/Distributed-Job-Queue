#!/usr/bin/env bash
# deploy/aws/deploy.sh IMAGE: roll IMAGE out to the ECS services.
#
# For the server and worker services: copy the current task definition with
# the new image, register it as a new revision, point the service at it, and
# wait. ECS's deployment circuit breaker rolls back a deploy whose tasks
# never become healthy; this script then fails, because the service ended on
# the old revision. The tools task definition (loadgen/verify) gets the new
# image too.
set -euo pipefail
IMAGE=$1
CLUSTER=${CLUSTER:-jobqueue}

register() { # current task definition ARN -> new revision ARN with IMAGE
  aws ecs describe-task-definition --task-definition "$1" --query taskDefinition --output json |
    IMAGE="$IMAGE" python3 -c '
import json, os, sys
td = json.load(sys.stdin)
td["containerDefinitions"][0]["image"] = os.environ["IMAGE"]
for k in ("taskDefinitionArn", "revision", "status", "requiresAttributes",
          "compatibilities", "registeredAt", "registeredBy"):
    td.pop(k, None)
print(json.dumps(td))' >/tmp/td.json
  aws ecs register-task-definition --cli-input-json file:///tmp/td.json \
    --query taskDefinition.taskDefinitionArn --output text
}

new_tools=$(register jobqueue-tools)
echo "tools -> $new_tools"

declare -a services=(server worker)
declare -a targets=()
for svc in "${services[@]}"; do
  cur=$(aws ecs describe-services --cluster "$CLUSTER" --services "$svc" \
    --query 'services[0].taskDefinition' --output text)
  new=$(register "$cur")
  aws ecs update-service --cluster "$CLUSTER" --service "$svc" --task-definition "$new" >/dev/null
  echo "$svc: $cur -> $new"
  targets+=("$new")
  # Servers first: workers come up against servers already on the new code.
  [ "$svc" = server ] && aws ecs wait services-stable --cluster "$CLUSTER" --services server
done
aws ecs wait services-stable --cluster "$CLUSTER" --services "${services[@]}"

# "Stable" only means running == desired. Wait for each rollout to finish:
# COMPLETED, or FAILED when the circuit breaker gave up and rolled back
# (which leaves the service on the old revision).
fail=0
for i in "${!services[@]}"; do
  svc=${services[$i]}
  for _ in $(seq 1 60); do
    read -r td state <<<"$(aws ecs describe-services --cluster "$CLUSTER" --services "$svc" \
      --query 'services[0].deployments[?status==`PRIMARY`]|[0].[taskDefinition,rolloutState]' --output text)"
    [ "$state" != IN_PROGRESS ] && break
    sleep 10
  done
  if [ "$td" != "${targets[$i]}" ] || [ "$state" != COMPLETED ]; then
    echo "::error::$svc did not deploy: running $td ($state); the circuit breaker rolled back"
    fail=1
  else
    echo "$svc deployed: $td"
  fi
done
exit $fail
