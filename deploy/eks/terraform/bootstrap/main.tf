# One-time, long-lived resources for the EKS benchmark (deploy/eks/README.md). Applied once
# from a laptop, with local state; costs cents a month while idle:
#
#   - an S3 bucket: the cluster stacks' Terraform state (one key per run, native S3
#     locking) and the filtered ITCH file the load generator downloads
#   - ECR repositories for the five images (only the newest few images are kept)
#   - GitHub's OIDC provider and the role the benchmark workflow assumes (no static keys)
#   - an AWS Budgets alert
#   - activation of the cost-allocation tags (second apply, once AWS has seen the tags)

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "exchange-sim", "run-id" = "bootstrap" }
  }
}

data "aws_caller_identity" "me" {}
data "aws_partition" "p" {}

locals {
  account = data.aws_caller_identity.me.account_id
  bucket  = "exsim-${local.account}-${var.region}"
  images  = ["engine-node", "gateway", "risk-service", "md-query-service", "loadgen"]
}

# ---- State and data bucket ----------------------------------------------------------

resource "aws_s3_bucket" "state" {
  bucket = local.bucket
}

resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    id     = "old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = 30 }
  }
}

resource "aws_s3_bucket_policy" "state" {
  bucket = aws_s3_bucket.state.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "TlsOnly"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.state.arn, "${aws_s3_bucket.state.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}

# ---- Image repositories -------------------------------------------------------------

resource "aws_ecr_repository" "images" {
  for_each             = toset(local.images)
  name                 = "exsim/${each.key}"
  image_tag_mutability = "MUTABLE"
  force_delete         = true
}

resource "aws_ecr_lifecycle_policy" "images" {
  for_each   = aws_ecr_repository.images
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the newest 3 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 3 }
      action       = { type = "expire" }
    }]
  })
}

# ---- Budget alert and cost tags -----------------------------------------------------

# Account-wide, so it also catches anything the tags miss.
resource "aws_budgets_budget" "monthly" {
  name         = "exchange-sim-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = [
      { type = "ACTUAL", pct = 50 },
      { type = "ACTUAL", pct = 80 },
      { type = "FORECASTED", pct = 100 },
    ]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value.pct
      threshold_type             = "PERCENTAGE"
      notification_type          = notification.value.type
      subscriber_email_addresses = [var.budget_email]
    }
  }
}

# AWS only accepts a tag key here once it has seen it on a resource, which takes up to a
# day after the first tagged resource exists. So: apply once, then again the next day
# with activate_cost_tags = true.
resource "aws_ce_cost_allocation_tag" "tags" {
  for_each = var.activate_cost_tags ? toset(["project", "run-id"]) : toset([])
  tag_key  = each.key
  status   = "Active"
}
