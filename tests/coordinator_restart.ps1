# A coordinator saves its state, ends, and is started again: identities survive,
# load evidence does not, and the old boot stays out.
param([string]$ToolsDir, [string]$WorkDir)
$ErrorActionPreference = 'Stop'
if (-not $ToolsDir) { $ToolsDir = (Join-Path (Get-Location) 'build\tools') }
if (-not $WorkDir) { $WorkDir = (Join-Path (Get-Location) 'build\restart') }
. (Join-Path $PSScriptRoot 'processes.ps1')
$coordExe = Join-Path $ToolsDir 'cfcoordinator.exe'
$worker = Join-Path $ToolsDir 'cfworker.exe'
$idfile = Join-Path $WorkDir 'domain.id'
$state = Join-Path $WorkDir 'state.bin'
$passed = $false
try {
  New-WorkDir $WorkDir
  # ---- Phase 1: populate and save durable state while the worker is alive ----
  $first = Start-Coordinator $coordExe $state (Join-Path $WorkDir 'c1.log')
  $log = Join-Path $WorkDir 'drive.log'
  $a = Start-Tracked $worker @('--port', "$($first.Port)", '--scenario', 'drive', '--worker', '1', '--boot', '1', '--source', '1', '--sboot', '1', '--class', '3', '--bytes', '52428800', '--capacity', '104857600', '--offered', '120000000', '--serviced', '45000000', '--idfile', ('"{0}"' -f $idfile), '--stay') $log "$log.err"
  $null = Wait-Output $a $log 'DRIVE_OK'
  $domain = ((Get-Content -LiteralPath $idfile -Raw).Trim().Split(' '))[0]
  $live = Get-State $worker $first.Port $domain (Join-Path $WorkDir 'q_live.out')
  Assert ($live -ge 5 -and $live -le 8) "the domain is congested before the restart (state $live)"
  $code = Invoke-Worker $worker $first.Port @('--scenario', 'control', '--domain', $domain, '--path', ('"{0}"' -f $state)) (Join-Path $WorkDir 'control.out')
  Assert ($code -eq 0) 'the state is saved and the coordinator accepts the shutdown'
  $first.Process.WaitForExit()
  Assert ($first.Process.ExitCode -eq 0) 'the first coordinator ends by itself'
  $a.WaitForExit()

  # ---- Phase 2: a new coordinator loads it ----
  $second = Start-Coordinator $coordExe $state (Join-Path $WorkDir 'c2.log')
  Assert ((Read-Shared $second.Log) -match 'loaded state from .* \(epoch 2\)') 'the restart begins a new epoch'
  $restarted = Get-State $worker $second.Port $domain (Join-Path $WorkDir 'q_after_restart.out')
  Assert ($restarted -eq 12) "the load from before the restart is not current (state $restarted)"
  $stale = Invoke-Worker $worker $second.Port @('--scenario', 'register', '--worker', '1', '--boot', '1') (Join-Path $WorkDir 'stale.out')
  Assert ($stale -eq 1) 'the boot from before the restart is refused'
  # republish fresh evidence at a lower load (clears revalidation)
  $log2 = Join-Path $WorkDir 'resurrect.log'
  $a2 = Start-Tracked $worker @('--port', "$($second.Port)", '--scenario', 'resurrect', '--worker', '1', '--boot', '3', '--source', '1', '--sboot', '3', '--class', '1', '--bytes', '10485760', '--offered', '20000000', '--serviced', '18000000', '--idfile', ('"{0}"' -f $idfile), '--stay') $log2 "$log2.err"
  $null = Wait-Output $a2 $log2 'RESURRECT_OK'
  $fresh = Get-State $worker $second.Port $domain (Join-Path $WorkDir 'q_after_fresh.out')
  Assert ($fresh -eq 2) "the republished load is current (state $fresh)"
  $code = Invoke-Worker $worker $second.Port @('--scenario', 'shutdown') (Join-Path $WorkDir 'shutdown.out')
  Assert ($code -eq 0) 'the second coordinator accepts the shutdown'
  $second.Process.WaitForExit()
  Assert ($second.Process.ExitCode -eq 0) 'the second coordinator ends by itself'
  $a2.WaitForExit()
  $passed = $true
} catch {
  Write-Output "RESTART: $_"
} finally {
  Stop-Tracked
}
Write-Output ("RESTART " + $(if ($passed) { 'PASS' } else { 'FAIL' }))
exit $(if ($passed) { 0 } else { 1 })
