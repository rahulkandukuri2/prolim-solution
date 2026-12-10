<#
Runs `ci-scraper pipeline` for every client config (or one client), appending everything
to a dated log: scrape, load into Snowflake, score new rows with Cortex AI, run the
data-quality checks. The steps themselves live in the pipeline command, not here.

  .\automation\run_scrape.ps1 -Frequency daily
  .\automation\run_scrape.ps1 -Frequency weekly -Client dishtv
  .\automation\run_scrape.ps1 -LocalOnly            # scrape only (`ci-scraper run`)
  .\automation\run_scrape.ps1 -NoEnrich             # no Cortex AI scoring (--skip-enrich)

Scraping always writes local JSON lines first; the load runs after and skips what is
already in Snowflake, so a Snowflake outage never blocks scraping and the next run
catches up. Check warnings are logged only.

One run at a time: if another run is still going (e.g. the daily task when the weekly one
starts), this one waits for it, up to -LockWaitMinutes, so the two never write the same
state files or score the same rows twice.

Exit code: 0 = all ok, 1 = a source, the Snowflake load or an error-level check failed (or
could not run), or another run did not finish in time; 2 = config or setup error.
#>
param(
    [string]$Frequency = "daily",
    [string]$Client = "",
    [switch]$LocalOnly,
    [switch]$NoEnrich,
    [int]$LockWaitMinutes = 150
)

$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root ".venv\Scripts\python.exe"
if (-not (Test-Path $python)) {
    Write-Error "Virtualenv not found at $python"
    exit 2
}

$logDir = Join-Path $root "data\logs"
New-Item -ItemType Directory -Force $logDir | Out-Null
$log = Join-Path $logDir ("{0}.log" -f (Get-Date -Format "yyyy-MM-dd"))
# Per process, so a run never reads or deletes another run's output.
$outTmp = Join-Path $logDir ("_stdout_{0}.tmp" -f $PID)
$errTmp = Join-Path $logDir ("_stderr_{0}.tmp" -f $PID)

if ($Client) { $target = "--client $Client" } else { $target = "--all" }

$env:PYTHONPATH = Join-Path $root "src"
$env:PYTHONIOENCODING = "utf-8"

function Invoke-CiScraper([string]$arguments) {
    $proc = Start-Process -FilePath $python -ArgumentList "-m ci_scraper -v $arguments" `
        -WorkingDirectory $root -NoNewWindow -Wait -PassThru `
        -RedirectStandardOutput $outTmp -RedirectStandardError $errTmp
    foreach ($tmp in @($errTmp, $outTmp)) {
        if (Test-Path $tmp) {
            Get-Content $tmp -Encoding utf8 | Add-Content -Path $log -Encoding utf8
            Remove-Item $tmp -Confirm:$false
        }
    }
    return $proc.ExitCode
}

Add-Content -Path $log -Encoding utf8 -Value ("`n===== {0}  frequency={1}  target={2} =====" -f (Get-Date -Format "s"), $Frequency, $target)

# An exclusive handle on the lock file; Windows releases it if this process is killed.
$lockPath = Join-Path $logDir "run_scrape.lock"
$lock = $null
$announced = $false
$deadline = (Get-Date).AddMinutes($LockWaitMinutes)
while (-not $lock) {
    try {
        $lock = [System.IO.File]::Open($lockPath, "OpenOrCreate", "ReadWrite", "None")
    } catch [System.IO.IOException] {
        if ((Get-Date) -ge $deadline) {
            Add-Content -Path $log -Encoding utf8 -Value ("===== gave up {0}: another run still going after {1} min; exit=1 =====" -f (Get-Date -Format "s"), $LockWaitMinutes)
            exit 1
        }
        if (-not $announced) {
            Add-Content -Path $log -Encoding utf8 -Value "----- another run is in progress; waiting for it -----"
            $announced = $true
        }
        Start-Sleep -Seconds 30
    }
}

try {
    if ($LocalOnly) {
        $exitCode = Invoke-CiScraper "run $target --frequency $Frequency"
    } else {
        $options = if ($NoEnrich) { " --skip-enrich" } else { "" }
        $exitCode = Invoke-CiScraper "pipeline $target --frequency $Frequency$options"
    }
} finally {
    $lock.Dispose()
}

Add-Content -Path $log -Encoding utf8 -Value ("===== finished {0}  exit={1} =====" -f (Get-Date -Format "s"), $exitCode)
exit $exitCode
