# Printed after terraform apply — use these values when building and pushing images

output "ecr_radar_url" {
  description = "Radar ECR URL — docker build/push target for Dockerfile_radar"
  value       = aws_ecr_repository.radar.repository_url
}

output "ecr_vegetation_url" {
  description = "Vegetation ECR URL — docker build/push target for Dockerfile_vegetation"
  value       = aws_ecr_repository.vegetation.repository_url
}

output "batch_job_queue" {
  description = "Batch job queue name — used by all submit scripts"
  value       = aws_batch_job_queue.ndvi.name
}

output "batch_job_def_radar" {
  description = "Radar job definition name"
  value       = aws_batch_job_definition.radar.name
}

output "batch_job_def_vegetation" {
  description = "Vegetation job definition name"
  value       = aws_batch_job_definition.vegetation.name
}

output "cloudwatch_log_group" {
  description = "CloudWatch log group — where container logs appear"
  value       = aws_cloudwatch_log_group.ndvi.name
}

output "sns_alerts_arn" {
  description = "SNS topic ARN for job failure alerts (EventBridge rule pending permissions)"
  value       = aws_sns_topic.alerts.arn
}
