variable "aws_region" {
  description = "AWS region for the demo host. Must match your MongoDB Atlas cluster region (e.g., eu-west-1)."
  type        = string
  default     = "eu-west-1"
}

variable "instance_type" {
  description = "EC2 instance type sized for 5,000 writes/sec + 1,000 reads/sec burst testing."
  type        = string
  default     = "c6i.2xlarge"
}

variable "allowed_cidr" {
  description = "Required IPv4 CIDR allowed to access the Presenter Web UI (8080) and optional SSH (22), e.g. 203.0.113.10/32."
  type        = string

  validation {
    condition     = trimspace(var.allowed_cidr) != "" && can(cidrhost(var.allowed_cidr, 0)) && var.allowed_cidr != "0.0.0.0/0"
    error_message = "allowed_cidr is required, must be a valid IPv4 CIDR (e.g. YOUR.IP.ADDR/32), and must not be 0.0.0.0/0."
  }
}

variable "key_name" {
  description = "Optional existing EC2 Key Pair name for SSH access and launch.sh deployment."
  type        = string
  default     = ""
}

variable "enable_ssh" {
  description = "Allow inbound TCP 22 from allowed_cidr. Automatically enabled if key_name is non-empty."
  type        = bool
  default     = false
}

variable "vpc_id" {
  description = "Optional existing VPC ID. Leave empty to provision an isolated demo VPC, public subnet, and IGW."
  type        = string
  default     = ""
}

variable "subnet_id" {
  description = "Optional existing public Subnet ID (required only when vpc_id is specified)."
  type        = string
  default     = ""

  validation {
    condition     = var.vpc_id == "" || trimspace(var.subnet_id) != ""
    error_message = "subnet_id must be provided whenever vpc_id is specified."
  }
}

variable "project_name" {
  description = "Resource Name/Project prefix for AWS tags."
  type        = string
  default     = "nexthink-engage-demo"
}
