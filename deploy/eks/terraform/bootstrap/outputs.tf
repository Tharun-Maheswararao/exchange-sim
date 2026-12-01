# The repository variables the benchmark workflow reads (deploy/eks/README.md).
output "AWS_ROLE_ARN" { value = aws_iam_role.github.arn }
output "AWS_REGION" { value = var.region }
output "TF_STATE_BUCKET" { value = aws_s3_bucket.state.bucket }
output "ECR_REGISTRY" { value = "${local.account}.dkr.ecr.${var.region}.amazonaws.com" }
output "ITCH_S3_URI" { value = "s3://${aws_s3_bucket.state.bucket}/data/top40-1000.itch.gz" }
