<#
.SYNOPSIS
  Runs the local pipeline (Kafka + simulator + sink) with the sink writing to the S3 lake,
  using short-lived credentials for the least-privilege role rt-sink.

.DESCRIPTION
  1. Uses your login (profile rust-telemetry, -AwsProfile) to call sts:AssumeRole on rt-sink.
  2. Passes the temporary credentials (valid 1 hour) to the sink container via environment
     variables that exist only for this script's process. Nothing is written to disk.
  3. Starts the stack with docker-compose.s3.yml layered on top of docker-compose.yml.

  When the credentials expire the sink's uploads start failing; it stops without committing
  (no data loss) and you simply run this script again. On ECS the task role refreshes them
  automatically, so this limitation only exists for local runs.

.EXAMPLE
  ./deploy/run-sink-s3.ps1            # start / refresh credentials
  ./deploy/run-sink-s3.ps1 -Stop      # stop everything
#>
param(
    [string]$AwsProfile = "rust-telemetry",
    [string]$RoleArn,   # default: rt-sink in the account your profile is logged in to
    [switch]$Stop
)
$ErrorActionPreference = "Stop"

# Docker prints progress on stderr; in Windows PowerShell 5.1 that becomes a terminating error under
# "Stop". Run docker with "Continue" and judge success by its exit code instead.
function Invoke-Compose([string[]]$CmdArgs) {
    $ErrorActionPreference = "Continue"
    docker @compose @CmdArgs 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { throw "docker compose $($CmdArgs -join ' ') failed (exit $LASTEXITCODE)" }
}
Set-Location (Join-Path $PSScriptRoot "..")
$compose = @("compose", "-f", "docker-compose.yml", "-f", "docker-compose.s3.yml")

if ($Stop) {
    # compose still validates the override, so give it dummy values for the required variables.
    $env:AWS_ACCESS_KEY_ID = "x"; $env:AWS_SECRET_ACCESS_KEY = "x"; $env:AWS_SESSION_TOKEN = "x"; $env:LAKE_BUCKET = "x"
    try { Invoke-Compose @("stop") } finally { Remove-Item Env:AWS_ACCESS_KEY_ID, Env:AWS_SECRET_ACCESS_KEY, Env:AWS_SESSION_TOKEN, Env:LAKE_BUCKET }
    return
}

# The account ID is not hard-coded (the repo is public): ask STS which account the profile is in.
$account = aws sts get-caller-identity --profile $AwsProfile --query Account --output text
if (-not $account) { throw "Not logged in. Run: aws login --profile $AwsProfile" }
if (-not $RoleArn) { $RoleArn = "arn:aws:iam::${account}:role/rt-sink" }
$bucket = "rust-telemetry-lake-$account"

Write-Host "Assuming $RoleArn ..."
$c = aws sts assume-role --profile $AwsProfile --role-arn $RoleArn `
        --role-session-name "sink-local-$env:USERNAME" --duration-seconds 3600 `
        --query Credentials --output json | ConvertFrom-Json
if (-not $c) { throw "assume-role failed. Is your login still valid? Try: aws login --profile $AwsProfile" }

try {
    $env:AWS_ACCESS_KEY_ID     = $c.AccessKeyId
    $env:AWS_SECRET_ACCESS_KEY = $c.SecretAccessKey
    $env:AWS_SESSION_TOKEN     = $c.SessionToken
    $env:LAKE_BUCKET           = $bucket
    # --force-recreate so a re-run picks up the fresh credentials.
    Invoke-Compose @("up", "-d", "--build", "--force-recreate", "sink", "simulator")
} finally {
    Remove-Item Env:AWS_ACCESS_KEY_ID, Env:AWS_SECRET_ACCESS_KEY, Env:AWS_SESSION_TOKEN, Env:LAKE_BUCKET -ErrorAction SilentlyContinue
}

$local = [DateTime]::Parse($c.Expiration).ToLocalTime()
Write-Host ""
Write-Host "Sink is writing to s3://$bucket as role rt-sink." -ForegroundColor Green
Write-Host "Credentials expire at $($local.ToString('HH:mm')). Run this script again to refresh."
Write-Host "Logs:  docker compose logs -f sink"
Write-Host "Stop:  ./deploy/run-sink-s3.ps1 -Stop"
