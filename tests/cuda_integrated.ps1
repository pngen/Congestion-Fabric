# A CUDA worker registered with the coordinator is killed: its evidence is
# withdrawn, a replay of its boot is refused, a fresh CUDA worker takes over.
param([string]$ToolsDir, [string]$CudaDir, [string]$WorkDir)
$ErrorActionPreference = 'Stop'
if (-not $ToolsDir) { $ToolsDir = (Join-Path (Get-Location) 'build\tools') }
if (-not $CudaDir) { $CudaDir = (Join-Path (Get-Location) 'build\cuda') }
if (-not $WorkDir) { $WorkDir = (Join-Path (Get-Location) 'build\cudaint') }
. (Join-Path $PSScriptRoot 'processes.ps1')
$coordExe = Join-Path $ToolsDir 'cfcoordinator.exe'
$worker = Join-Path $ToolsDir 'cfworker.exe'
$cu = Join-Path $CudaDir 'cu_worker.exe'
$idfile = Join-Path $WorkDir 'domain.id'
$state = Join-Path $WorkDir 'state.bin'
$passed = $false
try {
  New-WorkDir $WorkDir
  $coord = Start-Coordinator $coordExe $state (Join-Path $WorkDir 'c.log')
  $port = $coord.Port
  $logA = Join-Path $WorkDir 'workerA.log'
  $a = Start-Tracked $cu @('--coord', '--port', "$port", '--scenario', 'work', '--worker', '1', '--boot', '1', '--source', '1', '--sboot', '1', '--class', '2', '--idfile', ('"{0}"' -f $idfile), '--stay') $logA "$logA.err"
  $m = Wait-Output $a $logA 'CUDA_INTEGRATED ready flow=(\d+) gen=(\d+) domain=(\d+)'
  $flow = $m.Groups[1].Value; $gen = $m.Groups[2].Value; $domain = $m.Groups[3].Value
  $before = Get-State $worker $port $domain (Join-Path $WorkDir 'q_before.out')
  Assert ($before -ge 5 -and $before -le 8) "the transfer load saturates the domain (state $before)"

  $a.Kill()
  $a.WaitForExit()
  $null = Wait-Output $coord.Process $coord.Log 'worker 1 boot 1 disconnected; fenced'
  $after = Get-State $worker $port $domain (Join-Path $WorkDir 'q_after.out')
  Assert ($after -eq 12) "the evidence of the dead worker is withdrawn (state $after)"
  $out = Join-Path $WorkDir 'replay.out'
  $code = Invoke-Worker $worker $port @('--scenario', 'replay', '--worker', '1', '--boot', '1', '--source', '1', '--sboot', '1', '--domain', $flow, '--dgen', $gen, '--offered', '999999', '--serviced', '999999', '--delta', '1000') $out
  Assert ($code -eq 0 -and (Read-Shared $out) -match 'all_rejected=1') 'the replay of the dead boot is refused'

  $logA2 = Join-Path $WorkDir 'workerAp.log'
  $a2 = Start-Tracked $cu @('--coord', '--port', "$port", '--scenario', 'resurrect', '--worker', '1', '--boot', '3', '--source', '1', '--sboot', '3', '--class', '1', '--idfile', ('"{0}"' -f $idfile), '--stay') $logA2 "$logA2.err"
  $null = Wait-Output $a2 $logA2 'CUDA_INTEGRATED prime-ready'
  $prime = Get-State $worker $port $domain (Join-Path $WorkDir 'q_after_prime.out')
  Assert ($prime -ge 1 -and $prime -le 10) "the fresh worker's evidence is current (state $prime)"
  $code = Invoke-Worker $worker $port @('--scenario', 'control', '--domain', $domain, '--path', ('"{0}"' -f $state)) (Join-Path $WorkDir 'control.out')
  Assert ($code -eq 0) 'the state is saved and the coordinator accepts the shutdown'
  $coord.Process.WaitForExit()
  Assert ($coord.Process.ExitCode -eq 0) 'the coordinator ends by itself'
  $a2.WaitForExit()
  Assert ($a2.ExitCode -eq 0) 'the fresh worker releases the device'
  $passed = $true
} catch {
  Write-Output "CUDA_INTEGRATED: $_"
} finally {
  Stop-Tracked
}
Write-Output ("CUDA_INTEGRATED " + $(if ($passed) { 'PASS' } else { 'FAIL' }))
exit $(if ($passed) { 0 } else { 1 })
