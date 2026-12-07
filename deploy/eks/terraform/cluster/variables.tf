variable "run_id" {
  description = "Identifies this run's resources (tag run-id, cluster exsim-<run_id>); the workflow uses its run id"
  type        = string
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "kubernetes_version" {
  description = "An EKS version in standard support (extended support costs 6x per cluster-hour)"
  type        = string
  default     = "1.37"
}

variable "state_bucket" {
  description = "The bootstrap bucket; the load generator reads the ITCH file from its data/ prefix"
  type        = string
}

variable "public_access_cidrs" {
  description = "Who may reach the cluster's API endpoint (IAM authentication is still required)"
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "admin_principal_arns" {
  description = "Extra IAM principals given cluster-admin, e.g. your own role for kubectl from a laptop"
  type        = list(string)
  default     = []
}

# One managed node group per role (plan section 15: separate node groups for Kafka, engines,
# gateways and load generators). Sizes match deploy/helm/exchange-sim/values-eks.yaml.
# The load generator is on-demand too: it runs the harness for hours, and a spot reclaim
# restarts its pod and loses the step in progress (it did, in the first full run).
variable "node_groups" {
  type = map(object({
    instance_types = list(string)
    size           = number
    capacity       = string
    taint          = bool
  }))
  default = {
    kafka   = { instance_types = ["m7i.xlarge"], size = 3, capacity = "ON_DEMAND", taint = true }
    engine  = { instance_types = ["c7i.2xlarge"], size = 4, capacity = "ON_DEMAND", taint = true }
    edge    = { instance_types = ["c7i.xlarge"], size = 2, capacity = "ON_DEMAND", taint = false }
    loadgen = { instance_types = ["c7i.2xlarge"], size = 1, capacity = "ON_DEMAND", taint = true }
  }
}
