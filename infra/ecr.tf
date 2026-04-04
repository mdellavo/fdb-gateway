resource "aws_ecr_repository" "gateway" {
  name                 = "${var.cluster_name}/fdb-gateway"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_repository" "status_exporter" {
  name                 = "${var.cluster_name}/fdb-status-exporter"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

# Lifecycle policy: keep only the 10 most recent images in each repo
resource "aws_ecr_lifecycle_policy" "gateway" {
  repository = aws_ecr_repository.gateway.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep last 10 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = { type = "expire" }
    }]
  })
}

resource "aws_ecr_lifecycle_policy" "status_exporter" {
  repository = aws_ecr_repository.status_exporter.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep last 10 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = { type = "expire" }
    }]
  })
}

# Allow EKS node role to pull images from both repos
data "aws_iam_policy_document" "ecr_pull" {
  statement {
    effect = "Allow"
    principals {
      type        = "AWS"
      identifiers = [module.eks.eks_managed_node_groups["main"].iam_role_arn]
    }
    actions = [
      "ecr:GetDownloadUrlForLayer",
      "ecr:BatchGetImage",
      "ecr:BatchCheckLayerAvailability",
    ]
  }
}

resource "aws_ecr_repository_policy" "gateway" {
  repository = aws_ecr_repository.gateway.name
  policy     = data.aws_iam_policy_document.ecr_pull.json
}

resource "aws_ecr_repository_policy" "status_exporter" {
  repository = aws_ecr_repository.status_exporter.name
  policy     = data.aws_iam_policy_document.ecr_pull.json
}
