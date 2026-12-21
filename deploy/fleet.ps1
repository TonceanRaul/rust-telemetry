<#
.SYNOPSIS
  Start, stop or inspect the pipeline running on ECS Fargate (cluster "rust-telemetry"), or replay
  a time window from Kafka into the lake.

.DESCRIPTION
  The services are deployed with desiredCount 0, so they cost nothing until started.
    up      start Kafka, wait until it is healthy (topic created), then sink, simulator and live-api
    down    stop the simulator and live-api, let the sink drain and commit, then stop the sink and Kafka
    status  show desired/running tasks per service
    replay  re-process a time window from Kafka into s3://<lake>/replays/<id>/, as a one-off ECS task
            (same image, role, network and firewall as the sink; it never touches the live consumer
            group's offsets). Needs Kafka running, and the window must still be in Kafka: retention is
            24 h, and Kafka's storage is emptied whenever its task restarts.

  Running cost is roughly USD 0.08/hour. Always run "down" when you are finished. A replay task costs
  fractions of a cent.

.EXAMPLE
  ./deploy/fleet.ps1 up
  ./deploy/fleet.ps1 status
  ./deploy/fleet.ps1 replay -LastMinutes 10
  ./deploy/fleet.ps1 replay -From 2026-12-21T21:00:00Z -To 2026-12-21T21:05:00Z -Id demo-1
  ./deploy/fleet.ps1 down
#>
param(
    [Parameter(Mandatory)][ValidateSet("up", "down", "status", "replay")][string]$Action,
    # replay: start of the window (RFC 3339, e.g. 2026-12-21T21:00:00Z). Or use -LastMinutes.
    [string]$From,
    # replay: end of the window (exclusive). Default: the newest event when the replay starts.
    [string]$To,
    # replay: the window is the last N minutes (instead of -From/-To).
    [int]$LastMinutes = 0,
    # replay: output folder name under replays/ (a-z, 0-9, '-'). Default: r-<UTC timestamp>.
    [string]$Id,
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

function Write-JsonFile([object]$Value, [string]$Name) {
    # ASCII without BOM: the AWS CLI reads it with file://
    $file = Join-Path ([IO.Path]::GetTempPath()) $Name
    [IO.File]::WriteAllText($file, ($Value | ConvertTo-Json -Depth 10 -Compress), [Text.Encoding]::ASCII)
    return $file
}

function Start-Replay {
    # ---- the window and the id ----
    if ($LastMinutes -gt 0) {
        $script:From = [DateTime]::UtcNow.AddMinutes(-$LastMinutes).ToString("yyyy-MM-ddTHH:mm:ssZ")
    }
    if (-not $From) { throw "replay needs -From <RFC 3339 time> or -LastMinutes <n>" }
    if (-not $Id) { $script:Id = "r-" + [DateTime]::UtcNow.ToString("yyyyMMdd-HHmmss") }
    if ($Id -notmatch '^[a-z0-9-]{1,40}$') { throw "-Id may only use a-z, 0-9 and '-' (max 40 chars): '$Id'" }

    # ---- Kafka must be up: the replay reads from it ----
    $kafkaRunning = aws ecs describe-services --cluster $Cluster --services kafka --query "services[0].runningCount" --output text
    if ($kafkaRunning -ne "1") { throw "Kafka is not running, so there is nothing to replay. Start it with: ./deploy/fleet.ps1 up" }

    # ---- reuse the sink service's task definition and network (subnets, firewall, public IP) ----
    $svc = aws ecs describe-services --cluster $Cluster --services sink --query "services[0].{td:taskDefinition,net:networkConfiguration}" --output json | ConvertFrom-Json
    $cmd = @("sink", "replay", "--from", $From, "--id", $Id)
    if ($To) { $cmd += @("--to", $To) }
    $overrides = Write-JsonFile @{ containerOverrides = @(@{ name = "sink"; command = $cmd }) } "rt-replay-overrides.json"
    $network = Write-JsonFile $svc.net "rt-replay-network.json"

    Write-Host "Replaying from $From to $(if ($To) { $To } else { 'the newest event' }) into replays/$Id/ ..."
    $taskArn = aws ecs run-task --cluster $Cluster --launch-type FARGATE --task-definition $svc.td `
        --network-configuration "file://$network" --overrides "file://$overrides" `
        --started-by "fleet-replay" --query "tasks[0].taskArn" --output text
    if ($LASTEXITCODE -ne 0 -or -not $taskArn -or $taskArn -eq "None") { throw "run-task failed" }
    $taskId = $taskArn.Split("/")[-1]
    Write-Host "  task $taskId started; waiting for it to finish (usually 1-2 minutes)..."

    # ---- wait (own loop: the CLI waiter gives up after 10 minutes) ----
    $deadline = (Get-Date).AddMinutes(30)
    do {
        Start-Sleep -Seconds 10
        $t = aws ecs describe-tasks --cluster $Cluster --tasks $taskArn `
            --query "tasks[0].{status:lastStatus,exit:containers[0].exitCode,reason:stoppedReason}" --output json | ConvertFrom-Json
        Write-Host "  $($t.status)"
    } while ($t.status -ne "STOPPED" -and (Get-Date) -lt $deadline)

    # ---- result: the sink's own log lines for this task ----
    $lines = aws logs get-log-events --log-group-name /rust-telemetry/sink --log-stream-name "sink/sink/$taskId" `
        --query "events[].message" --output json | ConvertFrom-Json
    foreach ($line in $lines) {
        try { $j = $line | ConvertFrom-Json } catch { continue }
        $msg = $j.fields.message
        if ($msg -match "replay|nothing to replay|progress|error|failed") {
            $extra = ($j.fields.PSObject.Properties | Where-Object { $_.Name -ne "message" } | ForEach-Object { "$($_.Name)=$($_.Value)" }) -join " "
            Write-Host "    $msg $extra"
        }
    }
    if ($t.status -ne "STOPPED") { throw "replay still running after 30 minutes (task $taskId)" }
    if ($t.exit -ne 0) { throw "replay failed (exit code $($t.exit), $($t.reason)). Logs: /rust-telemetry/sink, stream sink/sink/$taskId" }

    Write-Host "Replay $Id complete: s3://<lake bucket>/replays/$Id/" -ForegroundColor Green
    Write-Host "Query it in Athena (workgroup rust-telemetry):  SELECT count(*) FROM telemetry.replays WHERE replay_id = '$Id'"
    Write-Host "Compare with the live lake: saved query '09 Replay check', with replay_id = '$Id'."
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
    "replay" { Start-Replay }
}
