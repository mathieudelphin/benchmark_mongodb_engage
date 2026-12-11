terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

data "aws_ami" "al2023" {
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023*-x86_64"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

data "aws_availability_zones" "available" {
  state = "available"
}

resource "aws_vpc" "demo" {
  count = var.vpc_id == "" ? 1 : 0

  cidr_block           = "10.42.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name      = "${var.project_name}-vpc"
    Project   = var.project_name
    ManagedBy = "terraform"
  }
}

resource "aws_internet_gateway" "demo" {
  count = var.vpc_id == "" ? 1 : 0

  vpc_id = aws_vpc.demo[0].id

  tags = {
    Name      = "${var.project_name}-igw"
    Project   = var.project_name
    ManagedBy = "terraform"
  }
}

resource "aws_subnet" "demo" {
  count = var.vpc_id == "" ? 1 : 0

  vpc_id                  = aws_vpc.demo[0].id
  cidr_block              = "10.42.1.0/24"
  availability_zone       = data.aws_availability_zones.available.names[0]
  map_public_ip_on_launch = true

  tags = {
    Name      = "${var.project_name}-public-subnet"
    Project   = var.project_name
    ManagedBy = "terraform"
  }
}

resource "aws_route_table" "demo" {
  count = var.vpc_id == "" ? 1 : 0

  vpc_id = aws_vpc.demo[0].id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.demo[0].id
  }

  tags = {
    Name      = "${var.project_name}-public-rt"
    Project   = var.project_name
    ManagedBy = "terraform"
  }
}

resource "aws_route_table_association" "demo" {
  count = var.vpc_id == "" ? 1 : 0

  subnet_id      = aws_subnet.demo[0].id
  route_table_id = aws_route_table.demo[0].id
}

locals {
  effective_vpc_id    = var.vpc_id != "" ? var.vpc_id : aws_vpc.demo[0].id
  effective_subnet_id = var.vpc_id != "" ? var.subnet_id : aws_subnet.demo[0].id
  ssh_enabled         = var.enable_ssh || trimspace(var.key_name) != ""
}

resource "aws_security_group" "demo" {
  name        = "${var.project_name}-sg"
  description = "Security group for Nexthink Engage MongoDB Atlas TFW demo host"
  vpc_id      = local.effective_vpc_id

  ingress {
    description = "Presenter Web UI (FastAPI/Uvicorn)"
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = [var.allowed_cidr]
  }

  dynamic "ingress" {
    for_each = local.ssh_enabled ? [1] : []
    content {
      description = "Optional SSH access restricted to allowed_cidr"
      from_port   = 22
      to_port     = 22
      protocol    = "tcp"
      cidr_blocks = [var.allowed_cidr]
    }
  }

  egress {
    description = "DNS UDP for Atlas SRV resolution"
    from_port   = 53
    to_port     = 53
    protocol    = "udp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    description = "DNS TCP fallback for Atlas SRV resolution"
    from_port   = 53
    to_port     = 53
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    description = "HTTPS for OS packages, Docker Hub, and Atlas control plane"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    description = "MongoDB Atlas TLS driver connectivity"
    from_port   = 27017
    to_port     = 27017
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name      = "${var.project_name}-sg"
    Project   = var.project_name
    ManagedBy = "terraform"
  }
}

resource "aws_instance" "demo" {
  ami                         = data.aws_ami.al2023.id
  instance_type               = var.instance_type
  subnet_id                   = local.effective_subnet_id
  vpc_security_group_ids      = [aws_security_group.demo.id]
  associate_public_ip_address = true
  key_name                    = trimspace(var.key_name) != "" ? var.key_name : null
  user_data                   = file("${path.module}/../user_data.sh")
  user_data_replace_on_change = true

  metadata_options {
    http_endpoint = "enabled"
    http_tokens   = "required"
  }

  root_block_device {
    volume_size = 30
    volume_type = "gp3"
    encrypted   = true
  }

  tags = {
    Name      = var.project_name
    Project   = var.project_name
    Purpose   = "nexthink-engage-tfw-demo"
    ManagedBy = "terraform"
  }
}
