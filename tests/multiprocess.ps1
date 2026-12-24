# Two workers share a domain, one of them dies and comes back, the coordinator
# saves its state and ends. Real processes over framed loopback TCP.
param([string]$ToolsDir, [string]$WorkDir)
$ErrorActionPreference = 'Stop'
if (-not $ToolsDir) { $ToolsDir = (Join-Path (Get-Location) 'build\tools') }
if (-not $WorkDir) { $WorkDir = (Join-Path (Get-Location) 'build\mp') }
. (Join-Path $PSScriptRoot 'processes.ps1')
$coordExe = Join-Path $ToolsDir 'cfcoordinator.exe'
$worker = Join-Path $ToolsDir 'cfworker.exe'
$cli = Join-Path $ToolsDir 'cfcli.exe'
$idfile = Join-Path $WorkDir 'domain.id'
$state = Join-Path $WorkDir 'state.bin'
$passed = $false
try {
  New-WorkDir $WorkDir
  $coord = Start-Coordinator $coordExe $state (Join-Path $WorkDir 'coord.log')
  $port = $coord.Port

  # --- worker A creates the domain and stays alive; worker B competes ---
  $logA = Join-Path $WorkDir 'workerA.log'
  $a = Start-Tracked $worker @('--port', "$port", '--scenario', 'drive', '--worker', '1', '--boot', '1', '--source', '1', '--sboot', '1', '--class', '3', '--bytes', '52428800', '--capacity', '104857600', '--offered', '120000000', '--serviced', '45000000', '--idfile', ('"{0}"' -f $idfile), '--stay') $logA "$logA.err"
  $null = Wait-Output $a $logA 'DRIVE_OK'
  $domain = ((Get-Content -LiteralPath $idfile -Raw).Trim().Split(' '))[0]
  $logB = Join-Path $WorkDir 'workerB.log'
  $b = Start-Tracked $worker @('--port', "$port", '--scenario', 'compete', '--worker', '2', '--boot', '1', '--source', '2', '--sboot', '1', '--class', '1', '--bytes', '52428800', '--offered', '130000000', '--serviced', '60000000', '--idfile', ('"{0}"' -f $idfile), '--stay') $logB "$logB.err"
  $null = Wait-Output $b $logB 'CONGESTION state=\d+'
  $before = Get-State $worker $port $domain (Join-Path $WorkDir 'q_before_death.out')
  Assert ($before -ge 5 -and $before -le 8) "both workers together saturate the domain (state $before)"

  # --- worker A dies; the evidence worker B published stays current ---
  $a.Kill()
  $a.WaitForExit()
  $null = Wait-Output $coord.Process $coord.Log 'worker 1 boot 1 disconnected; fenced'
  $after = Get-State $worker $port $domain (Join-Path $WorkDir 'q_after_death.out')
  Assert ($after -eq $before) "worker B's evidence is untouched by worker A's death (state $after)"
  $stale = Invoke-Worker $worker $port @('--scenario', 'register', '--worker', '1', '--boot', '1') (Join-Path $WorkDir 'stale.out')
  Assert ($stale -eq 1) 'the dead boot is refused'

  # --- worker A comes back with the next boot and republishes a lower load ---
  $logA2 = Join-Path $WorkDir 'resurrect.log'
  $a2 = Start-Tracked $worker @('--port', "$port", '--scenario', 'resurrect', '--worker', '1', '--boot', '2', '--source', '1', '--sboot', '2', '--class', '1', '--bytes', '10485760', '--offered', '20000000', '--serviced', '20000000', '--idfile', ('"{0}"' -f $idfile), '--stay') $logA2 "$logA2.err"
  $null = Wait-Output $a2 $logA2 'RESURRECT_OK'
  $fresh = Get-State $worker $port $domain (Join-Path $WorkDir 'q_after_resurrect.out')
  Assert ($fresh -eq 2) "the fresh evidence is healthy (state $fresh)"

  # --- save and shut down: every client ends with the coordinator ---
  $code = Invoke-Worker $worker $port @('--scenario', 'control', '--domain', $domain, '--path', ('"{0}"' -f $state)) (Join-Path $WorkDir 'control.out')
  Assert ($code -eq 0) 'the state is saved and the coordinator accepts the shutdown'
  $coord.Process.WaitForExit()
  Assert ($coord.Process.ExitCode -eq 0) 'the coordinator ends by itself'
  $a2.WaitForExit()
  $b.WaitForExit()
  $p = Start-Tracked $cli @('--state', ('"{0}"' -f $state)) (Join-Path $WorkDir 'cli.out') (Join-Path $WorkDir 'cli.err')
  $p.WaitForExit()
  Assert ($p.ExitCode -eq 0 -and (Read-Shared (Join-Path $WorkDir 'cli.out')) -match 'state=REVALIDATION_REQUIRED') 'the saved state loads and asks for fresh evidence'
  $passed = $true
} catch {
  Write-Output "MULTIPROCESS: $_"
} finally {
  Stop-Tracked
}
Write-Output ("MULTIPROCESS " + $(if ($passed) { 'PASS' } else { 'FAIL' }))
exit $(if ($passed) { 0 } else { 1 })
