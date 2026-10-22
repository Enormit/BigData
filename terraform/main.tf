# Data sources
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

# Random suffix to guarantee unique S3 bucket names globally
resource "random_id" "bucket_suffix" {
  byte_length = 4
}

# Fetch default VPC and subnets for EC2 placement
data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

# Fetch latest Amazon Linux 2023 AMI (includes AWS CLI v2 pre-installed)
data "aws_ami" "amazon_linux_2023" {
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}
