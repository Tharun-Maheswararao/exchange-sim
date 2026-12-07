# The role GitHub Actions assumes through OIDC: only workflow runs on this repository's
# main branch can assume it. The repository uses GitHub's immutable OIDC subject, which
# names the owner and repository by name and numeric id, so a renamed or re-created
# repository with the same name cannot assume the role.

resource "aws_iam_openid_connect_provider" "github" {
  count          = var.create_github_oidc_provider ? 1 : 0
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_openid_connect_provider" "github" {
  count = var.create_github_oidc_provider ? 0 : 1
  url   = "https://token.actions.githubusercontent.com"
}

locals {
  github_provider_arn = var.create_github_oidc_provider ? aws_iam_openid_connect_provider.github[0].arn : data.aws_iam_openid_connect_provider.github[0].arn
  role_prefix         = "arn:${data.aws_partition.p.partition}:iam::${local.account}:role/exsim-"
}

resource "aws_iam_role" "github" {
  name                 = "exsim-github-bench"
  max_session_duration = 21600 # a benchmark job can run for up to 6 hours
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = local.github_provider_arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "${var.github_subject_prefix}:ref:refs/heads/main"
        }
      }
    }]
  })
}

# What the cluster stack, the image pushes, the teardown and the sweeper need. IAM is
# limited to roles named exsim-*; EC2 and EKS are broad (the stack creates a VPC, node
# groups and launch templates), and the budget alert is the backstop.
resource "aws_iam_role_policy" "github" {
  name = "exsim-bench"
  role = aws_iam_role.github.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "Eks", Effect = "Allow", Action = ["eks:*"], Resource = "*" },
      { Sid = "Ec2", Effect = "Allow", Action = ["ec2:*", "autoscaling:Describe*"], Resource = "*" },
      { Sid = "ElbSweep", Effect = "Allow", Action = ["elasticloadbalancing:Describe*", "elasticloadbalancing:DeleteLoadBalancer"], Resource = "*" },
      {
        Sid    = "IamOwnRoles"
        Effect = "Allow"
        Action = [
          "iam:CreateRole", "iam:DeleteRole", "iam:GetRole", "iam:UpdateRole", "iam:TagRole", "iam:UntagRole",
          "iam:ListRoleTags", "iam:PassRole", "iam:AttachRolePolicy", "iam:DetachRolePolicy",
          "iam:PutRolePolicy", "iam:GetRolePolicy", "iam:DeleteRolePolicy", "iam:ListRolePolicies",
          "iam:ListAttachedRolePolicies", "iam:ListInstanceProfilesForRole", "iam:UpdateAssumeRolePolicy",
        ]
        Resource = "${local.role_prefix}*"
      },
      { Sid = "IamRead", Effect = "Allow", Action = ["iam:GetPolicy", "iam:GetPolicyVersion", "iam:ListPolicyVersions"], Resource = "*" },
      {
        Sid       = "ServiceLinkedRoles"
        Effect    = "Allow"
        Action    = "iam:CreateServiceLinkedRole"
        Resource  = "*"
        Condition = { StringEquals = { "iam:AWSServiceName" = ["eks.amazonaws.com", "eks-nodegroup.amazonaws.com", "autoscaling.amazonaws.com", "spot.amazonaws.com"] } }
      },
      # EKS checks with the caller's own credentials whether its service-linked roles exist
      # before it creates a node group, and refuses to go on if it may not look.
      { Sid = "ServiceLinkedRoleRead", Effect = "Allow", Action = "iam:GetRole", Resource = "arn:${data.aws_partition.p.partition}:iam::${local.account}:role/aws-service-role/*" },
      { Sid = "EcrLogin", Effect = "Allow", Action = "ecr:GetAuthorizationToken", Resource = "*" },
      {
        Sid    = "EcrPush"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:CompleteLayerUpload", "ecr:DescribeImages",
          "ecr:GetDownloadUrlForLayer", "ecr:InitiateLayerUpload", "ecr:PutImage", "ecr:UploadLayerPart",
        ]
        Resource = [for r in aws_ecr_repository.images : r.arn]
      },
      { Sid = "StateList", Effect = "Allow", Action = "s3:ListBucket", Resource = aws_s3_bucket.state.arn },
      {
        Sid      = "StateObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = ["${aws_s3_bucket.state.arn}/runs/*", "${aws_s3_bucket.state.arn}/results/*"]
      },
      { Sid = "Data", Effect = "Allow", Action = "s3:GetObject", Resource = "${aws_s3_bucket.state.arn}/data/*" },
      { Sid = "TagRead", Effect = "Allow", Action = "tag:GetResources", Resource = "*" },
      { Sid = "SsmEksAmis", Effect = "Allow", Action = "ssm:GetParameter", Resource = "arn:${data.aws_partition.p.partition}:ssm:*::parameter/aws/service/eks/*" },
    ]
  })
}
