# Run as Administrator after preparing the lab's disks and cloud-init ISOs.
[CmdletBinding()]
param(
    [string]$VmRoot = 'D:\VMs\AirTraffic-Lab',
    [switch]$StartLab
)

$ErrorActionPreference = 'Stop'
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = [Security.Principal.WindowsPrincipal]::new($identity)
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Run this script in PowerShell as Administrator.'
}

$nodes = @(
    @{ Name = 'airtraffic-control-01'; Cpu = 2; Memory = 4GB; Uplink = '02414C4B0111'; Lab = '02414C4B0211' },
    @{ Name = 'airtraffic-worker-data-01'; Cpu = 4; Memory = 6GB; Uplink = '02414C4B0121'; Lab = '02414C4B0221' },
    @{ Name = 'airtraffic-worker-compute-01'; Cpu = 4; Memory = 8GB; Uplink = '02414C4B0122'; Lab = '02414C4B0222' }
)
$switchName = 'AirTraffic-Lab'
$hostAddress = '10.77.10.1'
$oldName = 'airtraffic-k8s'

Start-Transcript -Path (Join-Path $VmRoot 'hyperv-setup.log') -Append
try {
    $null = Get-VMSwitch -Name 'Default Switch'
    foreach ($node in $nodes) {
        $dir = Join-Path $VmRoot $node.Name
        $null = Get-Item -LiteralPath (Join-Path $dir 'os.vhdx'), (Join-Path $dir 'seed.iso')
        if (Get-VM -Name $node.Name -ErrorAction SilentlyContinue) {
            throw "A VM named $($node.Name) already exists. Inspect the previous run before retrying."
        }
    }

    $switch = Get-VMSwitch -Name $switchName -ErrorAction SilentlyContinue
    if ($switch -and $switch.SwitchType -ne 'Internal') {
        throw "Switch $switchName already exists and is not Internal."
    }
    $hostAlias = "vEthernet ($switchName)"
    $conflict = Get-NetRoute -AddressFamily IPv4 -DestinationPrefix '10.77.10.0/24' -ErrorAction SilentlyContinue |
        Where-Object InterfaceAlias -ne $hostAlias
    if ($conflict) { throw 'The lab subnet 10.77.10.0/24 already has a route on another interface.' }

    if (-not $switch) { $null = New-VMSwitch -Name $switchName -SwitchType Internal }
    if (-not (Get-NetIPAddress -InterfaceAlias $hostAlias -IPAddress $hostAddress -ErrorAction SilentlyContinue)) {
        $null = New-NetIPAddress -InterfaceAlias $hostAlias -IPAddress $hostAddress -PrefixLength 24
    }

    foreach ($node in $nodes) {
        $dir = Join-Path $VmRoot $node.Name
        $vhd = Join-Path $dir 'os.vhdx'
        $seed = Join-Path $dir 'seed.iso'
        $vm = New-VM -Name $node.Name -Generation 2 -MemoryStartupBytes $node.Memory `
            -VHDPath $vhd -SwitchName 'Default Switch' -Path $dir
        Set-VMProcessor -VM $vm -Count $node.Cpu
        Set-VMMemory -VM $vm -DynamicMemoryEnabled $false
        Set-VMFirmware -VM $vm -EnableSecureBoot On -SecureBootTemplate MicrosoftUEFICertificateAuthority
        Set-VM -VM $vm -AutomaticStartAction Nothing -AutomaticStopAction ShutDown -AutomaticCheckpointsEnabled $false
        Get-VMNetworkAdapter -VM $vm | Set-VMNetworkAdapter -StaticMacAddress $node.Uplink
        Add-VMNetworkAdapter -VMName $node.Name -Name 'Cluster' -SwitchName $switchName -StaticMacAddress $node.Lab
        Add-VMDvdDrive -VMName $node.Name -Path $seed
    }

    if ($StartLab) {
        $oldVm = Get-VM -Name $oldName -ErrorAction SilentlyContinue
        if ($oldVm -and $oldVm.State -ne 'Off') {
            if ($oldVm.State -ne 'Running') { throw "Legacy VM is $($oldVm.State). Shut it down before booting the lab." }
            Stop-VM -VM $oldVm -Confirm:$false
        }
        if ($oldVm) {
            $backup = Join-Path $VmRoot ('legacy-export-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
            Export-VM -VM $oldVm -Path $backup
            Write-Host "Legacy VM exported to $backup"
        }
        foreach ($node in $nodes) { Start-VM -Name $node.Name }
    }
    Get-VM -Name $nodes.Name | Format-Table Name, State, ProcessorCount, MemoryAssigned
} finally {
    Stop-Transcript
}
