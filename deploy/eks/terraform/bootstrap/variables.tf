variable "region" {
  type    = string
  default = "us-east-1"
}

variable "github_subject_prefix" {
  description = <<-EOT
    The OIDC subject prefix of the repository whose main branch may assume the role:
    gh api repos/<owner>/<repo>/actions/oidc/customization/sub (sub_claim_prefix). With the
    immutable subject it is repo:<owner>@<owner id>/<repo>@<repo id>.
  EOT
  type        = string
  default     = "repo:Tharun-Maheswararao@181285189/exchange-sim@1472683841"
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
