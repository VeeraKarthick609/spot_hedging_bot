terraform {
  required_version = ">= 1.0"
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

# VPC and Networking
module "vpc" {
  source = "terraform-aws-modules/vpc/aws"
  version = "5.0.0"

  name = "hedging-bot-vpc"
  cidr = "10.0.0.0/16"

  azs             = ["${var.aws_region}a", "${var.aws_region}b"]
  private_subnets = ["10.0.1.0/24", "10.0.2.0/24"]
  public_subnets  = ["10.0.101.0/24", "10.0.102.0/24"]

  enable_nat_gateway = true
  single_nat_gateway = true

  tags = var.common_tags
}

# ECR Repository
resource "aws_ecr_repository" "hedging_bot" {
  name                 = "hedging-bot"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  tags = var.common_tags
}

# RDS PostgreSQL Database
resource "aws_db_subnet_group" "hedging_bot" {
  name       = "hedging-bot-db-subnet-group"
  subnet_ids = module.vpc.private_subnets

  tags = var.common_tags
}

resource "aws_security_group" "rds" {
  name_prefix = "hedging-bot-rds-"
  vpc_id      = module.vpc.vpc_id

  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.ecs_tasks.id]
  }

  tags = var.common_tags
}

resource "aws_db_instance" "hedging_bot" {
  identifier = "hedging-bot-db"

  engine         = "postgres"
  engine_version = "15.4"
  instance_class = "db.t3.micro"

  allocated_storage     = 20
  max_allocated_storage = 100
  storage_type         = "gp2"
  storage_encrypted    = true

  db_name  = "hedging_bot"
  username = "hedging_bot_admin"
  password = random_password.db_password.result

  vpc_security_group_ids = [aws_security_group.rds.id]
  db_subnet_group_name   = aws_db_subnet_group.hedging_bot.name

  backup_retention_period = 7
  backup_window          = "03:00-04:00"
  maintenance_window     = "sun:04:00-sun:05:00"

  skip_final_snapshot = true

  tags = var.common_tags
}

# ElastiCache Redis
resource "aws_elasticache_subnet_group" "hedging_bot" {
  name       = "hedging-bot-redis-subnet-group"
  subnet_ids = module.vpc.private_subnets
}

resource "aws_security_group" "redis" {
  name_prefix = "hedging-bot-redis-"
  vpc_id      = module.vpc.vpc_id

  ingress {
    from_port       = 6379
    to_port         = 6379
    protocol        = "tcp"
    security_groups = [aws_security_group.ecs_tasks.id]
  }

  tags = var.common_tags
}

resource "aws_elasticache_cluster" "hedging_bot" {
  cluster_id           = "hedging-bot-redis"
  engine               = "redis"
  node_type            = "cache.t3.micro"
  num_cache_nodes      = 1
  parameter_group_name = "default.redis7"
  port                 = 6379

  subnet_group_name          = aws_elasticache_subnet_group.hedging_bot.name
  security_group_ids         = [aws_security_group.redis.id]
  at_rest_encryption_enabled = true

  tags = var.common_tags
}

# ECS Cluster
resource "aws_ecs_cluster" "hedging_bot" {
  name = "hedging-bot-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }

  tags = var.common_tags
}

# ECS Task Definition
resource "aws_ecs_task_definition" "hedging_bot" {
  family                   = "hedging-bot"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = 1024
  memory                   = 2048
  execution_role_arn       = aws_iam_role.ecs_execution_role.arn
  task_role_arn            = aws_iam_role.ecs_task_role.arn

  container_definitions = jsonencode([
    {
      name  = "hedging-bot"
      image = "${aws_ecr_repository.hedging_bot.repository_url}:latest"

      portMappings = [
        {
          containerPort = 8000
          protocol      = "tcp"
        },
        {
          containerPort = 9090
          protocol      = "tcp"
        }
      ]

      environment = [
        {
          name  = "ENVIRONMENT"
          value = "production"
        },
        {
          name  = "DB_HOST"
          value = aws_db_instance.hedging_bot.endpoint
        },
        {
          name  = "DB_PORT"
          value = "5432"
        },
        {
          name  = "DB_NAME"
          value = "hedging_bot"
        },
        {
          name  = "REDIS_HOST"
          value = aws_elasticache_cluster.hedging_bot.cache_nodes[0].address
        },
        {
          name  = "REDIS_PORT"
          value = "6379"
        },
        {
          name  = "AWS_REGION"
          value = var.aws_region
        }
      ]

      secrets = [
        {
          name      = "TELEGRAM_TOKEN"
          valueFrom = aws_secretsmanager_secret.telegram_token.arn
        },
        {
          name      = "DB_PASSWORD"
          valueFrom = aws_secretsmanager_secret.db_password.arn
        },
        {
          name      = "DB_USER"
          valueFrom = aws_secretsmanager_secret.db_user.arn
        },
        {
          name      = "BYBIT_API_KEY"
          valueFrom = aws_secretsmanager_secret.bybit_api_key.arn
        },
        {
          name      = "BYBIT_SECRET"
          valueFrom = aws_secretsmanager_secret.bybit_secret.arn
        },
        {
          name      = "DERIBIT_API_KEY"
          valueFrom = aws_secretsmanager_secret.deribit_api_key.arn
        },
        {
          name      = "DERIBIT_SECRET"
          valueFrom = aws_secretsmanager_secret.deribit_secret.arn
        },
        {
          name      = "SENTRY_DSN"
          valueFrom = aws_secretsmanager_secret.sentry_dsn.arn
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.hedging_bot.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "ecs"
        }
      }

      healthCheck = {
        command     = ["CMD-SHELL", "curl -f http://localhost:8000/health/simple || exit 1"]
        interval    = 30
        timeout     = 5
        retries     = 3
        startPeriod = 60
      }
    }
  ])

  tags = var.common_tags
}

# ECS Service
resource "aws_ecs_service" "hedging_bot" {
  name            = "hedging-bot-service"
  cluster         = aws_ecs_cluster.hedging_bot.id
  task_definition = aws_ecs_task_definition.hedging_bot.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = module.vpc.private_subnets
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.hedging_bot.arn
    container_name   = "hedging-bot"
    container_port   = 8000
  }

  depends_on = [aws_lb_listener.hedging_bot]

  tags = var.common_tags
}

# Application Load Balancer
resource "aws_lb" "hedging_bot" {
  name               = "hedging-bot-alb"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = module.vpc.public_subnets

  tags = var.common_tags
}

resource "aws_lb_target_group" "hedging_bot" {
  name     = "hedging-bot-tg"
  port     = 8000
  protocol = "HTTP"
  vpc_id   = module.vpc.vpc_id

  health_check {
    enabled             = true
    healthy_threshold   = 2
    interval            = 30
    matcher             = "200"
    path                = "/health/simple"
    port                = "traffic-port"
    protocol            = "HTTP"
    timeout             = 5
    unhealthy_threshold = 2
  }

  tags = var.common_tags
}

resource "aws_lb_listener" "hedging_bot" {
  load_balancer_arn = aws_lb.hedging_bot.arn
  port              = "80"
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.hedging_bot.arn
  }
}

# Security Groups
resource "aws_security_group" "alb" {
  name_prefix = "hedging-bot-alb-"
  vpc_id      = module.vpc.vpc_id

  ingress {
    from_port   = 80
    to_port     = 80
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.common_tags
}

resource "aws_security_group" "ecs_tasks" {
  name_prefix = "hedging-bot-ecs-tasks-"
  vpc_id      = module.vpc.vpc_id

  ingress {
    from_port       = 8000
    to_port         = 8000
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }

  ingress {
    from_port       = 9090
    to_port         = 9090
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.common_tags
}

# IAM Roles
resource "aws_iam_role" "ecs_execution_role" {
  name = "hedging-bot-ecs-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_execution_role_policy" {
  role       = aws_iam_role.ecs_execution_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "ecs_task_role" {
  name = "hedging-bot-ecs-task-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
      }
    ]
  })
}

# Secrets Manager
resource "aws_secretsmanager_secret" "telegram_token" {
  name = "hedging-bot/telegram-token"
  tags = var.common_tags
}

resource "aws_secretsmanager_secret" "db_password" {
  name = "hedging-bot/db-password"
  tags = var.common_tags
}

resource "aws_secretsmanager_secret" "db_user" {
  name = "hedging-bot/db-user"
  tags = var.common_tags
}

resource "aws_secretsmanager_secret" "bybit_api_key" {
  name = "hedging-bot/bybit-api-key"
  tags = var.common_tags
}

resource "aws_secretsmanager_secret" "bybit_secret" {
  name = "hedging-bot/bybit-secret"
  tags = var.common_tags
}

resource "aws_secretsmanager_secret" "deribit_api_key" {
  name = "hedging-bot/deribit-api-key"
  tags = var.common_tags
}

resource "aws_secretsmanager_secret" "deribit_secret" {
  name = "hedging-bot/deribit-secret"
  tags = var.common_tags
}

resource "aws_secretsmanager_secret" "sentry_dsn" {
  name = "hedging-bot/sentry-dsn"
  tags = var.common_tags
}

# CloudWatch Logs
resource "aws_cloudwatch_log_group" "hedging_bot" {
  name              = "/ecs/hedging-bot"
  retention_in_days = 30

  tags = var.common_tags
}

# Random password for database
resource "random_password" "db_password" {
  length  = 16
  special = true
}

# Variables
variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "common_tags" {
  description = "Common tags for all resources"
  type        = map(string)
  default = {
    Project     = "hedging-bot"
    Environment = "production"
    ManagedBy   = "terraform"
  }
}

# Outputs
output "alb_dns_name" {
  description = "DNS name of the load balancer"
  value       = aws_lb.hedging_bot.dns_name
}

output "ecr_repository_url" {
  description = "URL of the ECR repository"
  value       = aws_ecr_repository.hedging_bot.repository_url
}

output "rds_endpoint" {
  description = "RDS endpoint"
  value       = aws_db_instance.hedging_bot.endpoint
}

output "redis_endpoint" {
  description = "Redis endpoint"
  value       = aws_elasticache_cluster.hedging_bot.cache_nodes[0].address
}
