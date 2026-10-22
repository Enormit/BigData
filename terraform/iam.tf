# ==============================================================================
# 1. AWS Glue IAM Role
# ==============================================================================
resource "aws_iam_role" "glue_service_role" {
  name = "${var.project_name}-${var.environment}-glue-role-${random_id.bucket_suffix.hex}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
      }
    ]
  })
}

# Attach AWS managed Glue Service Role policy
resource "aws_iam_role_policy_attachment" "glue_service_attachment" {
  role       = aws_iam_role.glue_service_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Custom policy for Glue to read/write project S3 buckets & CloudWatch logs
resource "aws_iam_policy" "glue_s3_access_policy" {
  name        = "${var.project_name}-${var.environment}-glue-s3-policy"
  description = "Allows AWS Glue job to read raw data, write processed parquet, and write logs"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*",
          aws_s3_bucket.processed.arn,
          "${aws_s3_bucket.processed.arn}/*",
          aws_s3_bucket.artifacts.arn,
          "${aws_s3_bucket.artifacts.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:*:*:/aws-glue/*"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "glue_s3_policy_attachment" {
  role       = aws_iam_role.glue_service_role.name
  policy_arn = aws_iam_policy.glue_s3_access_policy.arn
}

# ==============================================================================
# 2. EC2 Ingestion Node IAM Role & Instance Profile
# ==============================================================================
resource "aws_iam_role" "ec2_ingestion_role" {
  name = "${var.project_name}-${var.environment}-ec2-ingest-role-${random_id.bucket_suffix.hex}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ec2.amazonaws.com"
        }
      }
    ]
  })
}

# Attach AWS SSM Managed Policy (allows SSH-less secure access via AWS SSM Session Manager)
resource "aws_iam_role_policy_attachment" "ec2_ssm_attachment" {
  role       = aws_iam_role.ec2_ingestion_role.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# Custom policy for EC2 to upload raw dataset to S3 Raw Bucket
resource "aws_iam_policy" "ec2_s3_ingest_policy" {
  name        = "${var.project_name}-${var.environment}-ec2-s3-ingest-policy"
  description = "Allows EC2 instance to upload downloaded dataset to S3 Raw Bucket"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*"
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "ec2_s3_attachment" {
  role       = aws_iam_role.ec2_ingestion_role.name
  policy_arn = aws_iam_policy.ec2_s3_ingest_policy.arn
}

# EC2 Instance Profile
resource "aws_iam_instance_profile" "ec2_ingestion_profile" {
  name = "${var.project_name}-${var.environment}-ec2-profile-${random_id.bucket_suffix.hex}"
  role = aws_iam_role.ec2_ingestion_role.name
}
