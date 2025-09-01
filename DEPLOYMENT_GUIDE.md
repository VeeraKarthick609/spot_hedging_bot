# Hedging Bot - Production Deployment Guide

This guide covers deploying the improved hedging bot to AWS for real-time trading with real money.

## 🚀 Overview

The improved hedging bot includes:
- **Real Trading Execution** with multi-exchange support
- **Production Database** (PostgreSQL) with connection pooling
- **Comprehensive Monitoring** with Prometheus, Grafana, and Sentry
- **Risk Management** with position sizing and loss limits
- **Security** with AWS Secrets Manager and IAM roles
- **Scalability** with ECS Fargate and auto-scaling
- **Compliance** with full audit trails and reporting

## 📋 Prerequisites

### 1. AWS Account Setup
- AWS CLI configured with appropriate permissions
- Terraform installed (v1.0+)
- Docker installed
- Access to AWS services: ECS, RDS, ElastiCache, Secrets Manager, CloudWatch

### 2. Exchange API Keys
- **Bybit API Key & Secret** (for spot and perpetual futures)
- **Deribit API Key & Secret** (for options trading)
- **OKX API Key, Secret & Passphrase** (for smart order routing)

### 3. Monitoring Setup
- **Sentry DSN** for error tracking
- **Telegram Bot Token** for the bot interface
- **Admin Telegram Chat ID** for alerts

## 🏗️ Infrastructure Deployment

### Step 1: Deploy AWS Infrastructure

```bash
# Navigate to Terraform directory
cd deployment/aws/terraform

# Initialize Terraform
terraform init

# Plan the deployment
terraform plan

# Deploy infrastructure
terraform apply
```

This creates:
- VPC with public/private subnets
- RDS PostgreSQL database
- ElastiCache Redis cluster
- ECS Fargate cluster
- Application Load Balancer
- ECR repository
- Secrets Manager secrets
- CloudWatch log groups

### Step 2: Configure Secrets

Store your sensitive data in AWS Secrets Manager:

```bash
# Get your AWS account ID and region
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region)

# Store secrets
aws secretsmanager put-secret-value \
  --secret-id "hedging-bot/telegram-token" \
  --secret-string "YOUR_TELEGRAM_BOT_TOKEN"

aws secretsmanager put-secret-value \
  --secret-id "hedging-bot/bybit-api-key" \
  --secret-string "YOUR_BYBIT_API_KEY"

aws secretsmanager put-secret-value \
  --secret-id "hedging-bot/bybit-secret" \
  --secret-string "YOUR_BYBIT_SECRET"

aws secretsmanager put-secret-value \
  --secret-id "hedging-bot/deribit-api-key" \
  --secret-string "YOUR_DERIBIT_API_KEY"

aws secretsmanager put-secret-value \
  --secret-id "hedging-bot/deribit-secret" \
  --secret-string "YOUR_DERIBIT_SECRET"

aws secretsmanager put-secret-value \
  --secret-id "hedging-bot/sentry-dsn" \
  --secret-string "YOUR_SENTRY_DSN"
```

### Step 3: Build and Push Docker Image

```bash
# Get ECR repository URL
ECR_REPO=$(terraform output -raw ecr_repository_url)

# Login to ECR
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin $ECR_REPO

# Build image
docker build -t hedging-bot -f deployment/Dockerfile .

# Tag and push
docker tag hedging-bot:latest $ECR_REPO:latest
docker push $ECR_REPO:latest
```

### Step 4: Deploy Application

```bash
# Update ECS service
aws ecs update-service \
  --cluster hedging-bot-cluster \
  --service hedging-bot-service \
  --force-new-deployment
```

## 🔧 Configuration

### Environment Variables

Create a `.env` file for local development:

```env
# Core Settings
TELEGRAM_TOKEN=your_telegram_bot_token
ENVIRONMENT=production
DEBUG=false

# Database
DB_HOST=your_rds_endpoint
DB_PORT=5432
DB_NAME=hedging_bot
DB_USER=hedging_bot_admin
DB_PASSWORD=your_db_password

# Redis
REDIS_HOST=your_redis_endpoint
REDIS_PORT=6379

# AWS
AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key

# Exchange APIs
BYBIT_API_KEY=your_bybit_api_key
BYBIT_SECRET=your_bybit_secret
BYBIT_TESTNET=false

DERIBIT_API_KEY=your_deribit_api_key
DERIBIT_SECRET=your_deribit_secret
DERIBIT_TESTNET=false

OKX_API_KEY=your_okx_api_key
OKX_SECRET=your_okx_secret
OKX_PASSPHRASE=your_okx_passphrase
OKX_TESTNET=false

# Trading Settings
ENABLE_REAL_TRADING=true
MAX_POSITION_SIZE_USD=100000
MAX_DAILY_LOSS_USD=5000
MAX_SLIPPAGE_PCT=0.5
MIN_ORDER_SIZE_USD=10
MAX_ORDERS_PER_MINUTE=10

# Monitoring
SENTRY_DSN=your_sentry_dsn
TELEGRAM_ADMIN_CHAT_ID=your_admin_chat_id
LOG_LEVEL=INFO
```

### Risk Management Settings

Configure risk limits in the environment:

```env
# Risk Limits
DEFAULT_DELTA_THRESHOLD_USD=1000
DEFAULT_VAR_THRESHOLD_USD=5000
MAX_POSITION_SIZE_USD=100000
MAX_DAILY_LOSS_USD=5000
MAX_SLIPPAGE_PCT=0.5
```

## 📊 Monitoring Setup

### 1. Prometheus Configuration

The bot exposes metrics on port 9090. Configure Prometheus to scrape:

```yaml
scrape_configs:
  - job_name: 'hedging-bot'
    static_configs:
      - targets: ['your-alb-dns:9090']
    scrape_interval: 30s
```

### 2. Grafana Dashboards

Import the following dashboards:
- **Trading Metrics**: Orders, P&L, risk metrics
- **System Health**: Database, Redis, API response times
- **User Activity**: Active users, positions, alerts

### 3. Alerting Rules

Configure alerts for:
- High error rates (>10 errors/hour)
- Database connection failures
- Exchange API timeouts
- Unusual trading activity
- Risk limit breaches

## 🔒 Security Considerations

### 1. Network Security
- All services run in private subnets
- Database and Redis only accessible from ECS tasks
- Load balancer in public subnet with security groups

### 2. Secrets Management
- All API keys stored in AWS Secrets Manager
- Database credentials encrypted
- IAM roles with minimal required permissions

### 3. Access Control
- ECS tasks run with specific IAM roles
- No direct SSH access to containers
- All access logged to CloudWatch

## 🚨 Risk Management

### 1. Position Limits
- Maximum position size per user
- Daily loss limits
- Maximum leverage restrictions

### 2. Execution Controls
- Slippage protection
- Rate limiting per user
- Order size validation

### 3. Monitoring Alerts
- Real-time risk monitoring
- Automated alerts for limit breaches
- Emergency shutdown procedures

## 📈 Performance Optimization

### 1. Database Optimization
- Connection pooling with SQLAlchemy
- Indexed queries for performance
- Regular maintenance windows

### 2. Caching Strategy
- Redis for session data
- API response caching
- Rate limiting storage

### 3. Auto-scaling
- ECS service auto-scaling based on CPU/memory
- Database read replicas for high load
- Load balancer health checks

## 🔄 Deployment Process

### 1. Blue-Green Deployment
```bash
# Deploy new version
docker build -t hedging-bot:v2 .
docker tag hedging-bot:v2 $ECR_REPO:v2
docker push $ECR_REPO:v2

# Update task definition
aws ecs register-task-definition --cli-input-json file://task-definition-v2.json

# Update service
aws ecs update-service \
  --cluster hedging-bot-cluster \
  --service hedging-bot-service \
  --task-definition hedging-bot:v2
```

### 2. Rollback Procedure
```bash
# Rollback to previous version
aws ecs update-service \
  --cluster hedging-bot-cluster \
  --service hedging-bot-service \
  --task-definition hedging-bot:v1
```

## 🧪 Testing

### 1. Pre-deployment Testing
```bash
# Run unit tests
pytest tests/

# Run integration tests
pytest tests/integration/

# Test with paper trading
ENABLE_REAL_TRADING=false python main.py
```

### 2. Load Testing
```bash
# Test with multiple users
python scripts/load_test.py --users 100 --duration 300
```

### 3. Risk Testing
```bash
# Test risk limits
python scripts/risk_test.py --scenarios crash,vol_spike,flash_crash
```

## 📋 Maintenance

### 1. Database Maintenance
- Weekly backups
- Monthly performance analysis
- Quarterly index optimization

### 2. Security Updates
- Monthly dependency updates
- Quarterly security audits
- Annual penetration testing

### 3. Monitoring Review
- Daily health check review
- Weekly performance analysis
- Monthly capacity planning

## 🆘 Troubleshooting

### Common Issues

1. **Database Connection Failures**
   - Check security groups
   - Verify credentials in Secrets Manager
   - Check RDS instance status

2. **Exchange API Errors**
   - Verify API keys and permissions
   - Check rate limits
   - Monitor exchange status

3. **High Memory Usage**
   - Check for memory leaks
   - Optimize database queries
   - Increase ECS memory allocation

### Emergency Procedures

1. **Emergency Shutdown**
   ```bash
   # Stop all trading
   aws ecs update-service \
     --cluster hedging-bot-cluster \
     --service hedging-bot-service \
     --desired-count 0
   ```

2. **Database Recovery**
   - Restore from latest backup
   - Verify data integrity
   - Update application state

3. **Rollback to Safe State**
   - Deploy previous known-good version
   - Verify all systems operational
   - Resume trading with reduced limits

## 📞 Support

For issues and support:
- **Technical Issues**: Check CloudWatch logs and Sentry
- **Trading Issues**: Review risk metrics and alerts
- **Infrastructure**: Use AWS CloudTrail and CloudWatch

## 🔄 Updates and Upgrades

### Regular Updates
- Weekly dependency updates
- Monthly feature releases
- Quarterly major version updates

### Upgrade Process
1. Test in staging environment
2. Deploy to production with blue-green
3. Monitor for 24 hours
4. Rollback if issues detected

---

**⚠️ Important**: This bot trades with real money. Always test thoroughly in a paper trading environment before deploying to production. Monitor the system continuously and have emergency procedures in place.
