variable "region" {
  type    = string
  default = "us-east-1"
}

variable "github_repo" {
  description = "owner/name of the repository whose main branch may assume the role"
  type        = string
  default     = "Tharun-Maheswararao/exchange-sim"
}

variable "budget_usd" {
  type    = number
  default = 50
}

variable "budget_email" {
  description = "Where the budget alerts go (set it in terraform.tfvars, which is not committed)"
  type        = string
}

variable "create_github_oidc_provider" {
  description = "false if the account already has GitHub's OIDC provider (there can be only one)"
  type        = bool
  default     = true
}

variable "activate_cost_tags" {
  description = "true on the second apply, once AWS has seen the project and run-id tags"
  type        = bool
  default     = false
}
