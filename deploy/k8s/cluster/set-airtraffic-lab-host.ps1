# Run as Administrator once the new control plane answers on 10.77.10.11:6443.
[CmdletBinding()]
param([switch]$EnableTailscale)

$ErrorActionPreference = 'Stop'
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = [Security.Principal.WindowsPrincipal]::new($identity)
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Run this script in PowerShell as Administrator.'
}

Start-Transcript -Path 'D:\VMs\AirTraffic-Lab\hyperv-host.log' -Append
try {
    $null = Get-VM -Name airtraffic-control-01,airtraffic-worker-data-01,airtraffic-worker-compute-01
    Set-VM -Name airtraffic-control-01 -AutomaticStartAction Start -AutomaticStartDelay 0
    Set-VM -Name airtraffic-worker-data-01,airtraffic-worker-compute-01 -AutomaticStartAction Start -AutomaticStartDelay 20
    if (Get-VM -Name airtraffic-k8s -ErrorAction SilentlyContinue) {
        Set-VM -Name airtraffic-k8s -AutomaticStartAction Nothing
    }
    if ($EnableTailscale) {
        $tailscale = (Get-Command tailscale.exe).Source
        $target = 'tcp://127.0.0.1:16443'
        $serve = & $tailscale serve status --json | ConvertFrom-Json
        if ($LASTEXITCODE -ne 0) { throw 'Could not check Tailscale Serve status.' }
        if ($serve.TCP.'6443' -and $serve.TCP.'6443'.TCPForward -ne '127.0.0.1:16443') {
            throw 'Tailscale Serve TCP port 6443 is already in use.'
        }
        if (Get-NetTCPConnection -LocalAddress 127.0.0.1 -LocalPort 16443 -State Listen -ErrorAction SilentlyContinue) {
            throw 'Loopback TCP port 16443 is already in use.'
        }
        & netsh interface portproxy add v4tov4 listenaddress=127.0.0.1 listenport=16443 `
            connectaddress=10.77.10.11 connectport=6443 protocol=tcp
        if ($LASTEXITCODE -ne 0) { throw 'Failed to set up the loopback port proxy.' }
        & $tailscale serve --bg --tcp 6443 $target
        if ($LASTEXITCODE -ne 0) {
            & netsh interface portproxy delete v4tov4 listenaddress=127.0.0.1 listenport=16443 protocol=tcp
            throw 'Failed to enable Tailscale Serve for the Kubernetes API.'
        }
        & $tailscale serve status
    }
} finally {
    Stop-Transcript
}
