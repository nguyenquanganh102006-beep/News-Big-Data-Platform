param(
    [Parameter(Mandatory=$true)][ValidatePattern('^[A-Za-z0-9_-]{1,64}$')][string]$Session,
    [string]$Python = ".venv/Scripts/python.exe"
)
$ErrorActionPreference = "Stop"
Push-Location (Split-Path -Parent $PSScriptRoot)
function Invoke-PhaseFiveStep {
    $automatic = $env:PHASE5_CHAIN -eq "1"
    do {
        if ($automatic) {
            & $Python -m phase5.chain --wait-for $args[0]
            if ($LASTEXITCODE -ne 0) { throw "Phase 5 guard stopped before $args" }
        }
        & $Python -m phase5.launch @args
        $code = $LASTEXITCODE
        if ($code -eq 0) { return }
        if (!$automatic -or $code -ne 75) { throw "Phase 5 stopped at $args" }
        Start-Sleep -Seconds 60
    } while ($true)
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
        # The official runner still verifies Q0, pilot lock and live environment before any measurement.
        & $Python -m phase5.reuse --ready $Session $name
        if ($LASTEXITCODE -eq 3) {
            Invoke-PhaseFiveStep correctness @opts --broker-cpu $chosen.config.broker_cpu
        } elseif ($LASTEXITCODE -ne 0) {
            throw "Invalid Phase 5 checkpoint for $name"
        }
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
