# Adds (or with -Remove, removes) Startup-folder shortcuts that run the websocket recorder, the score
# recorder and the hourly Parquet build at login, without a console.
param([switch]$Remove)

$project = Split-Path -Parent $PSScriptRoot
$startup = [Environment]::GetFolderPath('Startup')
$apps = @(
    @{ Name = 'Polymarket WS Recorder'; Script = 'recorder\run_ws.pyw'; Description = 'Polymarket websocket recorder' },
    @{ Name = 'Polymarket Score Recorder'; Script = 'recorder\run_scores.pyw'; Description = 'Polymarket live score recorder' },
    @{ Name = 'Polymarket Parquet Builder'; Script = 'recorder\run_parquet.pyw'; Description = 'Builds Parquet tables from the websocket recording every hour' }
)

if ($Remove) {
    foreach ($app in $apps) {
        $shortcut = Join-Path $startup "$($app.Name).lnk"
        if (Test-Path $shortcut) { Remove-Item $shortcut -Confirm:$false; "Removed $shortcut" } else { "No $($app.Name) shortcut to remove." }
    }
    return
}

$pythonw = Join-Path $project '.venv\Scripts\pythonw.exe'
if (-not (Test-Path $pythonw)) { throw "Missing $pythonw. Create the venv first (see requirements.txt)." }

$shell = New-Object -ComObject WScript.Shell
foreach ($app in $apps) {
    $shortcut = Join-Path $startup "$($app.Name).lnk"
    $lnk = $shell.CreateShortcut($shortcut)
    $lnk.TargetPath = $pythonw
    $lnk.Arguments = "`"$(Join-Path $project $app.Script)`""
    $lnk.WorkingDirectory = $project
    $lnk.Description = $app.Description
    $lnk.Save()
    "Created $shortcut"
}
