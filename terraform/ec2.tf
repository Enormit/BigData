# Security Group for EC2 Ingestion Node
resource "aws_security_group" "ec2_ingest_sg" {
  count = var.enable_ec2_ingestion ? 1 : 0

  name        = "${var.project_name}-${var.environment}-ec2-ingest-sg"
  description = "Security group for EC2 Ingestion Node downloading and uploading dataset"
  vpc_id      = data.aws_vpc.default.id

  # Allow outbound HTTPS to Kaggle and AWS APIs
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "Allow all outbound traffic to Internet and AWS endpoints"
  }

  # Optional SSH ingress (controlled by variable)
  dynamic "ingress" {
    for_each = var.ssh_allowed_cidr != "" ? [1] : []
    content {
      from_port   = 22
      to_port     = 22
      protocol    = "tcp"
      cidr_blocks = [var.ssh_allowed_cidr]
      description = "SSH access from allowed CIDR"
    }
  }

  tags = {
    Name = "${var.project_name}-ec2-ingest-sg"
  }
}

# EC2 Ingestion Instance
resource "aws_instance" "ingestion_node" {
  count = var.enable_ec2_ingestion ? 1 : 0

  ami                  = data.aws_ami.amazon_linux_2023.id
  instance_type        = var.ec2_instance_type
  iam_instance_profile = aws_iam_instance_profile.ec2_ingestion_profile.name

  vpc_security_group_ids = [aws_security_group.ec2_ingest_sg[0].id]
  subnet_id              = tolist(data.aws_subnets.default.ids)[0]
  key_name               = var.ssh_key_name != "" ? var.ssh_key_name : null

  # High-performance root storage for 10GB+ dataset extraction
  root_block_device {
    volume_size           = var.ec2_ebs_volume_size
    volume_type           = "gp3"
    iops                  = 3000
    throughput            = 125
    delete_on_termination = true
    encrypted             = true
  }

  # Automated User-Data script to download from Kaggle and upload to S3
  user_data = templatefile("${path.module}/../ec2_scripts/user_data.sh.tpl", {
    raw_bucket_name  = aws_s3_bucket.raw.id
    dataset_filename = var.dataset_filename
    kaggle_username  = var.kaggle_username
    kaggle_key       = var.kaggle_key
    auto_shutdown    = var.ec2_auto_shutdown
  })

  user_data_replace_on_change = true

  tags = {
    Name = "${var.project_name}-ec2-ingestion-node"
    Role = "DataIngestion"
  }

  depends_on = [
    aws_s3_bucket.raw,
    aws_iam_role_policy_attachment.ec2_s3_attachment,
    aws_iam_role_policy_attachment.ec2_ssm_attachment
  ]
}
