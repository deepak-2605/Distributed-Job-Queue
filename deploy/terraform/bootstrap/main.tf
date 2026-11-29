# Long-lived, near-free resources created once:
#   - S3 bucket for the runtime layer's Terraform state (native S3 locking)
#   - ECR repository for the image (keeps the last 15 images)
#   - GitHub OIDC provider and a deploy role only this repo's main branch can
#     assume, so CI deploys with short-lived credentials and no stored keys
#   - a monthly cost budget with alerts
#
# State for this layer stays local (deploy/terraform/bootstrap/terraform.tfstate,
# git-ignored): it is the layer that creates the remote state bucket.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.71" }
  }
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "jobqueue", layer = "bootstrap" } }
}

variable "region" {
  type    = string
  default = "ap-south-1"
}

variable "github_repo" {
  type        = string
  default     = "deepak-2605/Distributed-Job-Queue"
  description = "owner/name of the repository allowed to deploy"
}

variable "github_repo_ids" {
  type        = string
  default     = "deepak-2605@108828387/Distributed-Job-Queue@1474650480"
  description = "the same repository as owner@id/repo@id, as GitHub's OIDC subject sends it"
}

variable "budget_usd" {
  type    = number
  default = 10
}

variable "budget_email" {
  type        = string
  default     = ""
  description = "where budget alerts go; empty creates the budget without alerts"
}

data "aws_caller_identity" "me" {}

# ---- Terraform state for the runtime layer --------------------------------

resource "aws_s3_bucket" "tfstate" {
  bucket        = "jobqueue-tfstate-${data.aws_caller_identity.me.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_versioning" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_public_access_block" "tfstate" {
  bucket                  = aws_s3_bucket.tfstate.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

# ---- Image registry -------------------------------------------------------

resource "aws_ecr_repository" "jobqueue" {
  name                 = "jobqueue"
  image_tag_mutability = "IMMUTABLE" # a tag is a commit; it never changes
  force_delete         = true
  image_scanning_configuration { scan_on_push = true }
}

resource "aws_ecr_lifecycle_policy" "jobqueue" {
  repository = aws_ecr_repository.jobqueue.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 15 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 15 }
      action       = { type = "expire" }
    }]
  })
}

# ---- GitHub Actions deploy role (OIDC) ------------------------------------

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_policy_document" "github_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # Only workflows running on this repo's main branch. GitHub may send the
    # subject with immutable owner/repo ids ("owner@id/repo@id"); those
    # survive renames and can't be claimed by a new repo with the same name.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values = compact([
        "repo:${var.github_repo}:ref:refs/heads/main",
        var.github_repo_ids == "" ? "" : "repo:${var.github_repo_ids}:ref:refs/heads/main",
      ])
    }
  }
}

resource "aws_iam_role" "github_deploy" {
  name               = "jobqueue-github-deploy"
  assume_role_policy = data.aws_iam_policy_document.github_trust.json
}

data "aws_iam_policy_document" "deploy" {
  statement {
    sid       = "EcrLogin"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }
  statement {
    sid = "EcrPush"
    actions = [
      "ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:CompleteLayerUpload",
      "ecr:DescribeImages", "ecr:InitiateLayerUpload", "ecr:PutImage", "ecr:UploadLayerPart",
    ]
    resources = [aws_ecr_repository.jobqueue.arn]
  }
  statement {
    sid = "EcsDeploy"
    actions = [
      "ecs:DescribeClusters", "ecs:DescribeServices", "ecs:DescribeTaskDefinition",
      "ecs:RegisterTaskDefinition", "ecs:UpdateService", "ecs:ListTasks", "ecs:DescribeTasks",
    ]
    resources = ["*"]
  }
  statement {
    sid       = "PassTaskRoles"
    actions   = ["iam:PassRole"]
    resources = ["arn:aws:iam::${data.aws_caller_identity.me.account_id}:role/jobqueue-*"]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "deploy" {
  role   = aws_iam_role.github_deploy.id
  policy = data.aws_iam_policy_document.deploy.json
}

# ---- Cost guard -----------------------------------------------------------

resource "aws_budgets_budget" "monthly" {
  name         = "jobqueue-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = var.budget_email == "" ? [] : [50, 90]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.budget_email]
    }
  }
}

output "state_bucket" { value = aws_s3_bucket.tfstate.bucket }
output "ecr_repository_url" { value = aws_ecr_repository.jobqueue.repository_url }
output "deploy_role_arn" { value = aws_iam_role.github_deploy.arn }
