# A real CUDA worker process is killed while it holds the device; a fresh one
# finds the device usable and does the same work.
param([string]$CudaDir, [string]$WorkDir)
$ErrorActionPreference = 'Stop'
if (-not $CudaDir) { $CudaDir = (Join-Path (Get-Location) 'build\cuda') }
if (-not $WorkDir) { $WorkDir = (Join-Path (Get-Location) 'build\cudadeath') }
. (Join-Path $PSScriptRoot 'processes.ps1')
$cu = Join-Path $CudaDir 'cu_worker.exe'
$passed = $false
try {
  New-WorkDir $WorkDir
  $log = Join-Path $WorkDir 'hold.log'
  $p = Start-Tracked $cu @('--hold') $log "$log.err"
  $null = Wait-Output $p $log 'CUDA_WORKER_READY'
  Assert (-not $p.HasExited) 'the worker holds the device'
  $p.Kill()
  $p.WaitForExit()
  $again = Join-Path $WorkDir 'revalidate.log'
  $q = Start-Tracked $cu @('--revalidate') $again "$again.err"
  $q.WaitForExit()
  Assert ($q.ExitCode -eq 0 -and (Read-Shared $again) -match 'CUDA_WORKER_DONE ok=1') 'a fresh worker does the work again'
  $passed = $true
} catch {
  Write-Output "CUDA_DEATH: $_"
} finally {
  Stop-Tracked
}
Write-Output ("CUDA_DEATH " + $(if ($passed) { 'PASS' } else { 'FAIL' }))
exit $(if ($passed) { 0 } else { 1 })
