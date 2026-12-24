# Shared by the process tests. They wait for what a process says, never for a
# time, and stop only the processes that they started themselves.
$script:Started = @()

function Start-Tracked([string]$Exe, [string[]]$Arguments, [string]$Out, [string]$Err) {
  $p = Start-Process -FilePath $Exe -ArgumentList $Arguments -RedirectStandardOutput $Out -RedirectStandardError $Err -PassThru -WindowStyle Hidden
  $null = $p.Handle  # keeps the exit code available
  $script:Started += $p
  return $p
}

function Read-Shared([string]$Path) {
  if (-not (Test-Path -LiteralPath $Path)) { return '' }
  $s = New-Object System.IO.FileStream($Path, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::ReadWrite)
  try { return (New-Object System.IO.StreamReader($s)).ReadToEnd() } finally { $s.Dispose() }
}

# Returns the match once the process has written it; throws if it ends before.
function Wait-Output($Process, [string]$Path, [string]$Pattern) {
  while ($true) {
    $ended = $Process.HasExited
    $m = [regex]::Match((Read-Shared $Path), $Pattern)
    if ($m.Success) { return $m }
    if ($ended) { throw "process $($Process.Id) ended with code $($Process.ExitCode) before it wrote '$Pattern': $(Read-Shared $Path)" }
    Start-Sleep -Milliseconds 20
  }
}

# Starts a coordinator on a free port.
function Start-Coordinator([string]$Exe, [string]$State, [string]$Log) {
  $p = Start-Tracked $Exe @('--port', '0', '--state', ('"{0}"' -f $State)) "$Log.out" $Log
  $m = Wait-Output $p $Log 'listening on 127\.0\.0\.1:(\d+)\s'
  return @{ Process = $p; Port = [int]$m.Groups[1].Value; Log = $Log }
}

function Stop-Tracked {
  foreach ($p in $script:Started) {
    if (-not $p.HasExited) { try { $p.Kill() } catch { }; $p.WaitForExit() }
  }
}

function Assert([bool]$Condition, [string]$What) {
  if (-not $Condition) { throw "not true: $What" }
  Write-Output "  ok: $What"
}

function New-WorkDir([string]$Path) {
  if (Test-Path -LiteralPath $Path) { Get-ChildItem -LiteralPath $Path -File | Remove-Item -Force }
  else { New-Item -ItemType Directory -Force -Path $Path | Out-Null }
}

# Runs a worker scenario to its end and returns its exit code; the output goes to a file.
function Invoke-Worker([string]$Exe, [int]$Port, [string[]]$Arguments, [string]$Out) {
  $p = Start-Tracked $Exe (@('--port', "$Port") + $Arguments) $Out "$Out.err"
  $p.WaitForExit()
  return $p.ExitCode
}

# The congestion state that the coordinator reports for a domain.
function Get-State([string]$Exe, [int]$Port, [string]$Domain, [string]$Out) {
  $code = Invoke-Worker $Exe $Port @('--scenario', 'query', '--domain', $Domain) $Out
  $m = [regex]::Match((Read-Shared $Out), 'state=(\d+)')
  if ($code -ne 0 -or -not $m.Success) { throw "query failed with code ${code}: $(Read-Shared $Out)" }
  return [int]$m.Groups[1].Value
}
