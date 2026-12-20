<#
.SYNOPSIS
  Start, stop or inspect the pipeline running on ECS Fargate (cluster "rust-telemetry").

.DESCRIPTION
  The services are deployed with desiredCount 0, so they cost nothing until started.
    up      start Kafka, wait until it is healthy (topic created), then sink, simulator and live-api
    down    stop the simulator and live-api, let the sink drain and commit, then stop the sink and Kafka
    status  show desired/running tasks per service

  Running cost is roughly USD 0.08/hour. Always run "down" when you are finished.

.EXAMPLE
  ./deploy/fleet.ps1 up
  ./deploy/fleet.ps1 status
  ./deploy/fleet.ps1 down
#>
param(
    [Parameter(Mandatory)][ValidateSet("up", "down", "status")][string]$Action,
    [string]$AwsProfile = "rust-telemetry",
    [string]$Cluster = "rust-telemetry"
)
$ErrorActionPreference = "Stop"
$env:AWS_PROFILE = $AwsProfile

function Set-Count([string]$Service, [int]$Count) {
    aws ecs update-service --cluster $Cluster --service $Service --desired-count $Count --query "service.serviceName" --output text | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "update-service $Service failed" }
    Write-Host "  $Service -> desired $Count"
}

function Wait-Stable([string[]]$Services) {
    Write-Host "  waiting for $($Services -join ', ') to become stable..."
    aws ecs wait services-stable --cluster $Cluster --services $Services
    if ($LASTEXITCODE -ne 0) { throw "services did not stabilize; check: ./deploy/fleet.ps1 status, and CloudWatch logs /rust-telemetry/*" }
}

function Show-Status {
    aws ecs describe-services --cluster $Cluster --services kafka sink simulator live-api `
        --query "services[].{service:serviceName,desired:desiredCount,running:runningCount,pending:pendingCount,rollout:deployments[0].rolloutState}" `
        --output table
}

switch ($Action) {
    "up" {
        Write-Host "Starting Kafka..."
        Set-Count kafka 1
        Wait-Stable @("kafka")   # stable = task running AND broker health check passing
        Write-Host "Starting sink, simulator and live-api (web map backend)..."
        Set-Count sink 1
        Set-Count simulator 1
        Set-Count live-api 1
        Wait-Stable @("sink", "simulator", "live-api")
        Show-Status
        Write-Host "Running (~USD 0.08/hour). Live map: SiteUrl output of the stack. Data appears in S3 about a minute after start. Stop with: ./deploy/fleet.ps1 down" -ForegroundColor Yellow
    }
    "down" {
        Write-Host "Stopping simulator and live-api, then sink (it drains and commits on SIGTERM), then Kafka..."
        Set-Count simulator 0
        Set-Count live-api 0
        Set-Count sink 0
        Wait-Stable @("simulator", "live-api", "sink")
        Set-Count kafka 0
        Wait-Stable @("kafka")
        Show-Status
        Write-Host "Stopped. Nothing is running." -ForegroundColor Green
    }
    "status" { Show-Status }
}
