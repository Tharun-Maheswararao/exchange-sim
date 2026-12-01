output "cluster_name" { value = aws_eks_cluster.main.name }
output "region" { value = var.region }
output "kubeconfig_command" { value = "aws eks update-kubeconfig --region ${var.region} --name ${aws_eks_cluster.main.name}" }
