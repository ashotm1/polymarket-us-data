# Adds (or with -Remove, removes) the Task Scheduler task that runs derive/daily.py every evening at 19:30
# local time, without a console: fetch the exchange's new report days, then rebuild fills, results and book_levels.
# A run missed while the laptop slept starts at the next wake. Log: data\derived\logs\daily-<date>.log.
# The time limit (4 h) stops a hung run; a run stopped by it leaves the old tables (derive.write_parquet). It
# was 2 h until 2026-12-03, when a from-zero build of a larger table outgrew it and was stopped mid-write.
#   powershell -ExecutionPolicy Bypass -File derive\install_task.ps1
param([switch]$Remove)

$project = Split-Path -Parent $PSScriptRoot
$name = 'Polymarket Derive Daily'

if ($Remove) {
    if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) {
        Unregister-ScheduledTask -TaskName $name -Confirm:$false; "Removed task '$name'"
    } else { "No task '$name' to remove." }
    return
}

$pythonw = Join-Path $project '.venv\Scripts\pythonw.exe'
if (-not (Test-Path $pythonw)) { throw "No ${pythonw}: make the venv first." }
$action = New-ScheduledTaskAction -Execute $pythonw -Argument '-m derive.daily' -WorkingDirectory $project
$trigger = New-ScheduledTaskTrigger -Daily -At '19:30'
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Hours 4) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings -Force `
    -Description 'Fetches the exchange report days, then rebuilds results and book_levels (derive/daily.py)' | Out-Null
"Task '$name' runs daily at 19:30: $pythonw -m derive.daily (in $project)"
