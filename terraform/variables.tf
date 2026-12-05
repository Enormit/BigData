variable "aws_region" {
  description = "AWS Region to deploy resources"
  type        = string
  default     = "ap-southeast-1"
}

variable "project_name" {
  description = "Project identifier used in resource names"
  type        = string
  default     = "ecom-bigdata"
}

variable "environment" {
  description = "Deployment environment (e.g. dev, prod, staging)"
  type        = string
  default     = "dev"
}

# --- S3 Variables ---
variable "raw_data_prefix" {
  description = "Prefix folder for raw data ingestion inside raw bucket"
  type        = string
  default     = "input/"
}

variable "processed_data_prefix" {
  description = "Prefix folder for processed parquet data inside processed bucket"
  type        = string
  default     = "events/"
}

# --- EC2 Ingestion Variables ---
variable "enable_ec2_ingestion" {
  description = "Whether to provision the EC2 Ingestion instance for downloading Kaggle data"
  type        = bool
  default     = false
}

variable "ec2_instance_type" {
  description = "EC2 instance type for downloading and unzipping dataset"
  type        = string
  default     = "t3.medium"
}

variable "ec2_ebs_volume_size" {
  description = "Size in GB for EC2 root EBS volume (needs at least 35GB for 10GB zip + uncompressed)"
  type        = number
  default     = 35
}

variable "ssh_allowed_cidr" {
  description = "CIDR block allowed to SSH into EC2 (set to your IP/32 or 0.0.0.0/0 for testing)"
  type        = string
  default     = "0.0.0.0/0"
}

variable "ssh_key_name" {
  description = "Optional EC2 Key Pair name for SSH access (leave empty if using AWS SSM)"
  type        = string
  default     = ""
}

variable "kaggle_username" {
  description = "Kaggle username for downloading dataset via API (optional if downloading public mirror)"
  type        = string
  default     = ""
  sensitive   = true
}

variable "kaggle_key" {
  description = "Kaggle API key (optional if downloading public mirror)"
  type        = string
  default     = ""
  sensitive   = true
}

variable "dataset_filename" {
  description = "Target CSV file to extract from Kaggle zip (2019-Oct.csv or 2019-Nov.csv)"
  type        = string
  default     = "2019-Oct.csv"
}

variable "ec2_auto_shutdown" {
  description = "Whether EC2 should automatically power off after finishing uploading all data to S3 to save costs"
  type        = bool
  default     = true
}

# --- AWS Glue Variables ---
variable "glue_version" {
  description = "AWS Glue engine version"
  type        = string
  default     = "4.0"
}

variable "glue_worker_type" {
  description = "Glue worker type (G.1X or G.2X)"
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of distributed Glue workers (minimum 2: 1 driver + 1 executor)"
  type        = number
  default     = 2
}

variable "glue_job_timeout" {
  description = "Timeout in minutes for AWS Glue job to avoid unexpected charges"
  type        = number
  default     = 30
}

# --- Glue Demo Mode (Process a subset to demo quickly and cheaply) ---
variable "glue_demo_mode" {
  description = "If true, Glue Job only processes a sample subset of records for fast demo. Set false to process 100% full dataset."
  type        = bool
  default     = true
}

variable "glue_demo_limit" {
  description = "Maximum number of records to process when glue_demo_mode is enabled (e.g. 500,000 records)"
  type        = number
  default     = 500000
}
