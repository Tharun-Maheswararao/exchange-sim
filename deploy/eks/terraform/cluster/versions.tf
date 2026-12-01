terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
  # Partial configuration: the workflow passes bucket, key (runs/<run id>.tfstate) and
  # region with -backend-config. use_lockfile is S3's native locking (no DynamoDB table).
  backend "s3" {
    use_lockfile = true
    encrypt      = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = local.tags
  }
}
