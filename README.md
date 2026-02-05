# ALB Target Optimizer Load Test

## 1. Start Target Control Agent

```bash
docker stop target-optimizer-agent
docker rm target-optimizer-agent

docker run -d \
  --name target-optimizer-agent \
  --restart unless-stopped \
  --network host \
  -e TARGET_CONTROL_DATA_ADDRESS=0.0.0.0:80 \
  -e TARGET_CONTROL_CONTROL_ADDRESS=0.0.0.0:3000 \
  -e TARGET_CONTROL_DESTINATION_ADDRESS=127.0.0.1:8080 \
  -e TARGET_CONTROL_MAX_CONCURRENCY=1000 \
  public.ecr.aws/aws-elb/target-optimizer/target-control-agent:latest

docker logs -f target-optimizer-agent
```

## 2. Start Test Server

```bash
go run test_server.go
```

## 3. Run Load Test

```bash
go run loadtest_v2.go
```