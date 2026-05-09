# ── Provider ──────────────────────────────────────────────────────────────────
terraform {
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


# ── S3 Bucket (existing — not managed by Terraform) ───────────────────────────
data "aws_s3_bucket" "ndvi" {
  bucket = var.s3_bucket_name
}


# ── ECR Repositories ──────────────────────────────────────────────────────────
resource "aws_ecr_repository" "radar" {
  name                 = "${var.project}-radar"
  image_tag_mutability = "MUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = false
  }
}

resource "aws_ecr_repository" "vegetation" {
  name                 = "${var.project}-vegetation"
  image_tag_mutability = "MUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = false
  }
}


# ── IAM: Batch service role ───────────────────────────────────────────────────
resource "aws_iam_role" "batch_service" {
  name = "${var.project}-batch-service-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "batch.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "batch_service" {
  role       = aws_iam_role.batch_service.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSBatchServiceRole"
}


# ── IAM: EC2 instance role ────────────────────────────────────────────────────
resource "aws_iam_role" "batch_instance" {
  name = "${var.project}-batch-instance-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "batch_instance_ecs" {
  role       = aws_iam_role.batch_instance.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEC2ContainerServiceforEC2Role"
}

resource "aws_iam_role_policy_attachment" "batch_instance_s3" {
  role       = aws_iam_role.batch_instance.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
}

resource "aws_iam_role_policy_attachment" "batch_instance_cloudwatch" {
  role       = aws_iam_role.batch_instance.name
  policy_arn = "arn:aws:iam::aws:policy/CloudWatchLogsFullAccess"
}

resource "aws_iam_instance_profile" "batch_instance" {
  name = "${var.project}-batch-instance-profile"
  role = aws_iam_role.batch_instance.name
}


# ── IAM: Job execution role ───────────────────────────────────────────────────
resource "aws_iam_role" "job_execution" {
  name = "${var.project}-job-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "job_execution" {
  role       = aws_iam_role.job_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy_attachment" "job_execution_s3" {
  role       = aws_iam_role.job_execution.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
}


# ── CloudWatch Log Group ──────────────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "ndvi" {
  name              = "/aws/batch/${var.project}"
  retention_in_days = 7
}


# ── Networking: use default VPC ───────────────────────────────────────────────
data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

resource "aws_security_group" "batch" {
  name   = "${var.project}-batch-sg"
  vpc_id = data.aws_vpc.default.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}


# ── Batch Compute Environment ─────────────────────────────────────────────────
resource "aws_batch_compute_environment" "ndvi" {
  compute_environment_name = "${var.project}-compute"
  type                     = "MANAGED"
  service_role             = aws_iam_role.batch_service.arn

  compute_resources {
    type               = "EC2"
    instance_role      = aws_iam_instance_profile.batch_instance.arn
    instance_type      = [var.instance_type]
    min_vcpus          = 0
    max_vcpus          = var.max_vcpus
    subnets            = data.aws_subnets.default.ids
    security_group_ids = [aws_security_group.batch.id]
  }

  depends_on = [aws_iam_role_policy_attachment.batch_service]
}


# ── Batch Job Queue ───────────────────────────────────────────────────────────
resource "aws_batch_job_queue" "ndvi" {
  name     = "${var.project}-queue"
  state    = "ENABLED"
  priority = 1

  compute_environment_order {
    order               = 1
    compute_environment = aws_batch_compute_environment.ndvi.arn
  }
}


# ── Batch Job Definition: Radar (Sentinel-1 via GEE) ─────────────────────────
resource "aws_batch_job_definition" "radar" {
  name = "${var.project}-radar"
  type = "container"

  retry_strategy {
    attempts = 3
  }

  container_properties = jsonencode({
    image      = "${aws_ecr_repository.radar.repository_url}:latest"
    jobRoleArn = aws_iam_role.job_execution.arn

    resourceRequirements = [
      { type = "VCPU",   value = "2" },
      { type = "MEMORY", value = "14336" }
    ]

    environment = [
      { name = "S3_BUCKET", value = var.s3_bucket_name }
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.ndvi.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "radar"
      }
    }
  })
}


# ── Batch Job Definition: Vegetation (Sentinel-2 via STAC) ───────────────────
resource "aws_batch_job_definition" "vegetation" {
  name = "${var.project}-vegetation"
  type = "container"

  retry_strategy {
    attempts = 3
  }

  container_properties = jsonencode({
    image      = "${aws_ecr_repository.vegetation.repository_url}:latest"
    jobRoleArn = aws_iam_role.job_execution.arn

    resourceRequirements = [
      { type = "VCPU",   value = "2" },
      { type = "MEMORY", value = "14336" }
    ]

    environment = [
      { name = "S3_BUCKET", value = var.s3_bucket_name }
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.ndvi.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "vegetation"
      }
    }
  })
}


# ── SNS Topic: job failure alerts ─────────────────────────────────────────────
resource "aws_sns_topic" "alerts" {
  name = "${var.project}-job-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email != "" ? 1 : 0
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_sns_topic_policy" "allow_eventbridge" {
  arn = aws_sns_topic.alerts.arn

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sns:Publish"
      Resource  = aws_sns_topic.alerts.arn
    }]
  })
}


# ── EventBridge: trigger SNS on Batch job FAILED ─────────────────────────────
# Requires events:PutRule + events:PutTargets on ndvi-batch-user.
# Add those permissions then uncomment these resources.
#
# resource "aws_cloudwatch_event_rule" "batch_failed" {
#   name        = "${var.project}-job-failed"
#   description = "Fires when a Batch job exhausts all retry attempts and fails"
#   event_pattern = jsonencode({
#     source      = ["aws.batch"]
#     "detail-type" = ["Batch Job State Change"]
#     detail = {
#       status   = ["FAILED"]
#       jobQueue = [aws_batch_job_queue.ndvi.arn]
#     }
#   })
# }
#
# resource "aws_cloudwatch_event_target" "sns_alert" {
#   rule      = aws_cloudwatch_event_rule.batch_failed.name
#   target_id = "SendToSNS"
#   arn       = aws_sns_topic.alerts.arn
# }
