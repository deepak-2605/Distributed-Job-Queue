# The running system on AWS, created for a session and destroyed after:
#   VPC (2 public subnets, no NAT gateway) -> ElastiCache Redis, RDS Postgres,
#   ECS Fargate (Graviton/ARM64): server service, worker service, and a
#   "tools" task definition for one-off loadgen/verify runs.
#
# Workers find servers through Cloud Map DNS (one A record per server task)
# and round-robin across them, the same as the headless Service on kind.
# Services ignore task definition changes after creation: deploys come from
# CI (deploy.yml), which registers a new revision per commit.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.71" }
  }
  # bucket/key/region are passed at init (see the Makefile): the bucket name
  # includes the account id.
  backend "s3" {}
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "jobqueue", layer = "runtime" } }
}

variable "region" {
  type    = string
  default = "ap-south-1"
}

variable "image_tag" {
  type        = string
  description = "image tag (a commit sha) in the jobqueue ECR repository"
}

variable "server_count" {
  type    = number
  default = 2
}

variable "worker_count" {
  type    = number
  default = 3
}

data "aws_caller_identity" "me" {}
data "aws_availability_zones" "up" { state = "available" }
data "aws_ecr_repository" "jobqueue" { name = "jobqueue" }

locals {
  name  = "jobqueue"
  image = "${data.aws_ecr_repository.jobqueue.repository_url}:${var.image_tag}"
  azs   = slice(data.aws_availability_zones.up.names, 0, 2)
}

# ---- Network ---------------------------------------------------------------
# Public subnets only: tasks get public IPs to reach ECR and CloudWatch, which
# avoids a NAT gateway (the biggest fixed cost in a small VPC). Nothing is
# reachable from the internet: no security group allows inbound from outside.

resource "aws_vpc" "main" {
  cidr_block           = "10.40.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.name }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}

resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)
  availability_zone       = local.azs[count.index]
  map_public_ip_on_launch = true
  tags                    = { Name = "${local.name}-public-${count.index}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
}

resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_security_group" "app" {
  name        = "${local.name}-app"
  description = "ECS tasks: talk to each other, reach out to anything"
  vpc_id      = aws_vpc.main.id
  ingress {
    description = "gRPC and metrics between tasks"
    from_port   = 7070
    to_port     = 9091
    protocol    = "tcp"
    self        = true
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "redis" {
  name   = "${local.name}-redis"
  vpc_id = aws_vpc.main.id
  ingress {
    from_port       = 6379
    to_port         = 6379
    protocol        = "tcp"
    security_groups = [aws_security_group.app.id]
  }
}

resource "aws_security_group" "db" {
  name   = "${local.name}-db"
  vpc_id = aws_vpc.main.id
  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.app.id]
  }
}

# ---- Redis (ElastiCache) ---------------------------------------------------
# One node, no replica: cheapest. ElastiCache has no AOF, so a node failure
# loses the queue state; a replica with failover is the production setup.

resource "aws_elasticache_subnet_group" "redis" {
  name       = local.name
  subnet_ids = aws_subnet.public[*].id
}

resource "aws_elasticache_replication_group" "redis" {
  replication_group_id       = local.name
  description                = "job queue state"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = "cache.t4g.micro"
  num_cache_clusters         = 1
  parameter_group_name       = "default.redis7"
  port                       = 6379
  subnet_group_name          = aws_elasticache_subnet_group.redis.name
  security_group_ids         = [aws_security_group.redis.id]
  at_rest_encryption_enabled = true
  transit_encryption_enabled = false
  automatic_failover_enabled = false
  apply_immediately          = true
}

# ---- Postgres (RDS): the effects ledger --------------------------------------

resource "aws_db_subnet_group" "db" {
  name       = local.name
  subnet_ids = aws_subnet.public[*].id
}

resource "aws_db_instance" "pg" {
  identifier                  = local.name
  engine                      = "postgres"
  engine_version              = "17"
  instance_class              = "db.t4g.micro"
  allocated_storage           = 20
  storage_type                = "gp3"
  db_name                     = "jq"
  username                    = "jq"
  manage_master_user_password = true # RDS keeps the password in Secrets Manager
  db_subnet_group_name        = aws_db_subnet_group.db.name
  vpc_security_group_ids      = [aws_security_group.db.id]
  publicly_accessible         = false
  skip_final_snapshot         = true
  deletion_protection         = false
  backup_retention_period     = 0
  apply_immediately           = true
}

# ---- ECS -------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "ecs" {
  name              = "/ecs/${local.name}"
  retention_in_days = 3
}

data "aws_iam_policy_document" "ecs_tasks_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

# Used by ECS itself: pull the image, write logs, read the DB password.
resource "aws_iam_role" "execution" {
  name               = "${local.name}-task-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_trust.json
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "execution_secret" {
  role = aws_iam_role.execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue"]
      Resource = [aws_db_instance.pg.master_user_secret[0].secret_arn]
    }]
  })
}

# Used by the app: it calls no AWS APIs, so it has no permissions.
resource "aws_iam_role" "task" {
  name               = "${local.name}-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_trust.json
}

resource "aws_ecs_cluster" "main" {
  name = local.name
}

resource "aws_service_discovery_private_dns_namespace" "jq" {
  name = "jq.local"
  vpc  = aws_vpc.main.id
}

resource "aws_service_discovery_service" "server" {
  name = "server"
  dns_config {
    namespace_id   = aws_service_discovery_private_dns_namespace.jq.id
    routing_policy = "MULTIVALUE"
    dns_records {
      ttl  = 5
      type = "A"
    }
  }
}

locals {
  db_env = [
    { name = "DATABASE_URL", value = "postgres://jq@${aws_db_instance.pg.address}:5432/jq?sslmode=require" },
  ]
  db_secret = [
    { name = "PGPASSWORD", valueFrom = "${aws_db_instance.pg.master_user_secret[0].secret_arn}:password::" },
  ]
  logs = {
    logDriver = "awslogs"
    options = {
      awslogs-group         = aws_cloudwatch_log_group.ecs.name
      awslogs-region        = var.region
      awslogs-stream-prefix = "ecs"
    }
  }
  task_common = {
    requires_compatibilities = ["FARGATE"]
    network_mode             = "awsvpc"
    execution_role_arn       = aws_iam_role.execution.arn
    task_role_arn            = aws_iam_role.task.arn
  }
}

resource "aws_ecs_task_definition" "server" {
  family                   = "${local.name}-server"
  requires_compatibilities = local.task_common.requires_compatibilities
  network_mode             = local.task_common.network_mode
  execution_role_arn       = local.task_common.execution_role_arn
  task_role_arn            = local.task_common.task_role_arn
  cpu                      = 256
  memory                   = 512
  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }
  container_definitions = jsonencode([{
    name      = "server"
    image     = local.image
    essential = true
    command = [
      "/usr/local/bin/server", "-listen=:7070", "-metrics-addr=:9090",
      "-redis=${aws_elasticache_replication_group.redis.primary_endpoint_address}:6379",
    ]
    portMappings = [{ containerPort = 7070, protocol = "tcp" }, { containerPort = 9090, protocol = "tcp" }]
    healthCheck = {
      command     = ["CMD", "/usr/local/bin/jq", "-addr", "localhost:7070", "health"]
      interval    = 10
      timeout     = 5
      retries     = 3
      startPeriod = 10
    }
    stopTimeout      = 20
    logConfiguration = local.logs
  }])
}

resource "aws_ecs_task_definition" "worker" {
  family                   = "${local.name}-worker"
  requires_compatibilities = local.task_common.requires_compatibilities
  network_mode             = local.task_common.network_mode
  execution_role_arn       = local.task_common.execution_role_arn
  task_role_arn            = local.task_common.task_role_arn
  cpu                      = 256
  memory                   = 512
  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }
  container_definitions = jsonencode([{
    name      = "worker"
    image     = local.image
    essential = true
    command = [
      "/usr/local/bin/worker", "-addr=dns:///server.jq.local:7070", "-queue=default",
      "-concurrency=8", "-visibility=30s", "-metrics-addr=:9091",
    ]
    environment      = local.db_env
    secrets          = local.db_secret
    stopTimeout      = 30
    logConfiguration = local.logs
  }])
}

# For one-off runs (loadgen, verify, jq): the command is overridden per run.
resource "aws_ecs_task_definition" "tools" {
  family                   = "${local.name}-tools"
  requires_compatibilities = local.task_common.requires_compatibilities
  network_mode             = local.task_common.network_mode
  execution_role_arn       = local.task_common.execution_role_arn
  task_role_arn            = local.task_common.task_role_arn
  cpu                      = 512
  memory                   = 1024
  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }
  container_definitions = jsonencode([{
    name             = "tools"
    image            = local.image
    essential        = true
    command          = ["/usr/local/bin/jq", "-addr", "dns:///server.jq.local:7070", "stats"]
    environment      = local.db_env
    secrets          = local.db_secret
    logConfiguration = local.logs
  }])
}

resource "aws_ecs_service" "server" {
  name            = "server"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.server.arn
  desired_count   = var.server_count
  launch_type     = "FARGATE"
  network_configuration {
    subnets          = aws_subnet.public[*].id
    security_groups  = [aws_security_group.app.id]
    assign_public_ip = true
  }
  service_registries {
    registry_arn = aws_service_discovery_service.server.arn
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true # a deploy whose tasks never get healthy rolls back on its own
  }
  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 200
  lifecycle { ignore_changes = [task_definition] } # CI owns deploys
}

resource "aws_ecs_service" "worker" {
  name            = "worker"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.worker.arn
  desired_count   = var.worker_count
  launch_type     = "FARGATE"
  network_configuration {
    subnets          = aws_subnet.public[*].id
    security_groups  = [aws_security_group.app.id]
    assign_public_ip = true
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  lifecycle { ignore_changes = [task_definition] }
  depends_on = [aws_ecs_service.server]
}

output "cluster" { value = aws_ecs_cluster.main.name }
output "subnets" { value = join(",", aws_subnet.public[*].id) }
output "security_group" { value = aws_security_group.app.id }
output "redis" { value = aws_elasticache_replication_group.redis.primary_endpoint_address }
output "postgres" { value = aws_db_instance.pg.address }
