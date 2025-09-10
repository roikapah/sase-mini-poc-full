# SASE Mini-POC: Kafka + ECS Publisher + S3 (optional: HTTP Producer)

## What this does
- service3-publisher (ECS Fargate): consumes MSK topic `policy.build`, writes a policy blob and manifest to a private S3 bucket, then publishes a `policy.publish` event. Logs each step.
- simulate-s2 (local): sends a fake `policy.build` either directly to MSK or via HTTP Producer (API Gateway + Lambda in VPC).
- lambda-producer (in VPC): produces events to MSK inside the VPC.

## 0) Prereqs
- Node 18+, Docker, AWS CLI configured
- Permissions to deploy CloudFormation, ECR push, ECS, Lambda, MSK, S3

## 1) Deploy base infra
```bash
aws cloudformation deploy --stack-name mini-poc-network --template-file infra/cfn/01-network.yml --capabilities CAPABILITY_NAMED_IAM
aws cloudformation deploy --stack-name mini-poc-msk     --template-file infra/cfn/02-msk.yml
aws cloudformation deploy --stack-name mini-poc-ecr     --template-file infra/cfn/03-ecr.yml
aws cloudformation deploy --stack-name mini-poc-policies --template-file infra/cfn/07-policies-bucket.yml
```

## 2) Build & push publisher image
```bash
REPO_URI=$(aws cloudformation list-exports --query "Exports[?Name=='mini-poc:PublisherRepoUri'].Value" --output text)
REGION=$(aws configure get region)
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin $REPO_URI
docker build -f apps/service3-publisher/Dockerfile . -t service3-publisher:latest
docker tag  service3-publisher:latest ${REPO_URI}:latest
docker push ${REPO_URI}:latest
```

## 3) Get MSK brokers & deploy ECS publisher
```bash
# Get MSK cluster ARN then the TLS brokers string
CLUSTER_ARN=$(aws cloudformation list-exports --query "Exports[?Name=='mini-poc:MSKClusterArn'].Value" --output text)
BROKERS=$(aws kafka get-bootstrap-brokers --cluster-arn "$CLUSTER_ARN" --query BootstrapBrokerStringTls --output text)

# Get the policies bucket name
POLICY_BUCKET=$(aws cloudformation list-exports --query "Exports[?Name=='mini-poc:PoliciesBucketName'].Value" --output text)

# Deploy ECS service (publisher)
aws cloudformation deploy --stack-name mini-poc-ecs-publisher \
  --template-file infra/cfn/04-ecs-publisher.yml \
  --parameter-overrides ImageUri=${REPO_URI}:latest KafkaBrokers="$BROKERS" PolicyBucketName="$POLICY_BUCKET" \
  --capabilities CAPABILITY_NAMED_IAM
```

## 4) Build & deploy the HTTP Producer (Lambda in VPC)
```bash
aws cloudformation deploy --stack-name mini-poc-ecr-lambda --template-file infra/cfn/03b-ecr-lambda.yml
LAMBDA_REPO_URI=$(aws cloudformation list-exports --query "Exports[?Name=='mini-poc:LambdaProducerRepoUri'].Value" --output text)
REGION=$(aws configure get region)
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin $LAMBDA_REPO_URI
docker build -t lambda-producer:latest ./apps/lambda-producer
docker tag  lambda-producer:latest ${LAMBDA_REPO_URI}:latest
docker push ${LAMBDA_REPO_URI}:latest

aws cloudformation deploy --stack-name mini-poc-lambda-producer \
  --template-file infra/cfn/06-lambda-producer.yml \
  --parameter-overrides ImageUri=${LAMBDA_REPO_URI}:latest KafkaBrokers="$BROKERS" \
  --capabilities CAPABILITY_NAMED_IAM

PRODUCER_API_URL=$(aws cloudformation list-exports --query "Exports[?Name=='mini-poc:ProducerApiEndpoint'].Value" --output text)
echo $PRODUCER_API_URL
```

## 5) Send a policy.build event via HTTP Producer
```bash
cd apps/simulate-s2 && npm i
export AWS_REGION=$(aws configure get region)
export MODE=http
export PRODUCER_API_URL=$PRODUCER_API_URL
npm run dev
```

### (Optional) Direct to MSK (requires network access to VPC)
```bash
cd apps/simulate-s2 && npm i
export AWS_REGION=$(aws configure get region)
export MODE=direct
export KAFKA_BROKERS="$BROKERS"
npm run dev
```

## S3 object layout
- Bucket: exported as `mini-poc:PoliciesBucketName`
- Keys created by publisher:
  - Blob: `policies/<tenant_id>/<group-<id>|user-<id>/policy/v/<hash>.json`
  - Manifest: same path with `.manifest.json`

## Clean up
```bash
aws cloudformation delete-stack --stack-name mini-poc-ecs-publisher
aws cloudformation delete-stack --stack-name mini-poc-lambda-producer
aws cloudformation delete-stack --stack-name mini-poc-ecr-lambda
aws cloudformation delete-stack --stack-name mini-poc-ecr
aws cloudformation delete-stack --stack-name mini-poc-policies
aws cloudformation delete-stack --stack-name mini-poc-msk
aws cloudformation delete-stack --stack-name mini-poc-network
```

