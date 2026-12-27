param(
    [Parameter(Mandatory=$true)][ValidatePattern('^[A-Za-z0-9_-]{1,64}$')][string]$Session,
    [string]$Python = ".venv/Scripts/python.exe"
)
$ErrorActionPreference = "Stop"
Push-Location (Split-Path -Parent $PSScriptRoot)
function Invoke-PhaseFiveStep {
    & $Python -m phase5.launch @args
    if ($LASTEXITCODE -ne 0) { throw "Phase 5 stopped at $args" }
}
try {
    $profiles = "kafka-baseline","kafka-durable","redpanda-durable","rabbitmq-durable","redis-baseline","redis-durable"
    foreach ($name in $profiles) {
        $broker,$profile = $name.Split("-")
        $lock = Join-Path $PSScriptRoot "results/$Session/$name/lock.json"
        $opts = @($broker,"--profile",$profile,"--session",$Session)
        if (!(Test-Path -LiteralPath $lock)) {
            Invoke-PhaseFiveStep smoke @opts
            foreach ($cpu in 2,4,6) {
                Invoke-PhaseFiveStep pilot @opts --broker-cpu $cpu
            }
        }
        $chosen = Get-Content -LiteralPath $lock -Raw | ConvertFrom-Json
        Invoke-PhaseFiveStep correctness @opts --broker-cpu $chosen.config.broker_cpu
    }
    foreach ($name in $profiles) {
        $broker,$profile = $name.Split("-")
        $lock = Join-Path $PSScriptRoot "results/$Session/$name/lock.json"
        $chosen = Get-Content -LiteralPath $lock -Raw | ConvertFrom-Json
        Invoke-PhaseFiveStep resume $broker --profile $profile --session $Session --broker-cpu $chosen.config.broker_cpu
    }
    & $Python -m phase5.report --session $Session
    if ($LASTEXITCODE -ne 0) { throw "Phase 5 report failed" }
} finally {
    Pop-Location
}
