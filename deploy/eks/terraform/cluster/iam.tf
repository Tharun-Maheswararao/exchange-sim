data "aws_partition" "p" {}

locals {
  policy = "arn:${data.aws_partition.p.partition}:iam::aws:policy"
}

# ---- Control plane --------------------------------------------------------------------

resource "aws_iam_role" "cluster" {
  name = "${local.name}-cluster"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "eks.amazonaws.com" }, Action = ["sts:AssumeRole", "sts:TagSession"] }]
  })
}

resource "aws_iam_role_policy_attachment" "cluster" {
  role       = aws_iam_role.cluster.name
  policy_arn = "${local.policy}/AmazonEKSClusterPolicy"
}

# ---- Nodes ----------------------------------------------------------------------------

resource "aws_iam_role" "node" {
  name = "${local.name}-node"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "node" {
  for_each   = toset(["AmazonEKSWorkerNodePolicy", "AmazonEKS_CNI_Policy", "AmazonEC2ContainerRegistryReadOnly"])
  role       = aws_iam_role.node.name
  policy_arn = "${local.policy}/${each.key}"
}

# ---- Pod identities -------------------------------------------------------------------

locals {
  pod_identity_trust = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "pods.eks.amazonaws.com" }, Action = ["sts:AssumeRole", "sts:TagSession"] }]
  })
}

# The EBS CSI driver's controller: creates, tags, attaches and deletes the volumes.
resource "aws_iam_role" "ebs_csi" {
  name               = "${local.name}-ebs-csi"
  assume_role_policy = local.pod_identity_trust
}

resource "aws_iam_role_policy_attachment" "ebs_csi" {
  role       = aws_iam_role.ebs_csi.name
  policy_arn = "${local.policy}/service-role/AmazonEBSCSIDriverPolicy"
}

# The load generator: reads the filtered ITCH file from the bootstrap bucket.
resource "aws_iam_role" "loadgen" {
  name               = "${local.name}-loadgen"
  assume_role_policy = local.pod_identity_trust
}

resource "aws_iam_role_policy" "loadgen" {
  name = "read-itch"
  role = aws_iam_role.loadgen.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "s3:GetObject", Resource = "arn:${data.aws_partition.p.partition}:s3:::${var.state_bucket}/data/*" }]
  })
}

resource "aws_eks_pod_identity_association" "loadgen" {
  cluster_name    = aws_eks_cluster.main.name
  namespace       = "exsim-tools"
  service_account = "loadgen"
  role_arn        = aws_iam_role.loadgen.arn
}
