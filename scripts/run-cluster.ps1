# SettleChain cluster launcher (Windows PowerShell).
# Starts 3 real Node processes (A=4101, B=4102, C=4103), each in its own
# PowerShell window so judges can see them crash/restart independently.
# Data persists under server\data\<NODE_ID>\chain.json (delete that folder
# to reset to genesis, or use the dashboard's "Reset cluster" button).
$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot   # prototype root (parent of scripts\)
$Peers = 'A=http://127.0.0.1:4101,B=http://127.0.0.1:4102,C=http://127.0.0.1:4103'
$Nodes = @(
  @{ Id = 'A'; Port = 4101 },
  @{ Id = 'B'; Port = 4102 },
  @{ Id = 'C'; Port = 4103 }
)
foreach ($n in $Nodes) {
  $cmd = "`$env:NODE_ID='$($n.Id)'; `$env:PORT='$($n.Port)'; `$env:PEERS='$Peers'; Set-Location -LiteralPath '$Root'; node server/server.js"
  Start-Process powershell -ArgumentList '-NoExit', '-Command', $cmd
  Write-Host "started node $($n.Id) on port $($n.Port)"
}
Write-Host ''
Write-Host 'Cluster starting. Open the dashboard at:  http://127.0.0.1:4101/'
Write-Host 'Each node logs to its own window. Close a window (or Ctrl+C in it) to stop that node.'
Write-Host 'No dashboard? Wait a second for all 3 windows, then refresh http://127.0.0.1:4101/'
