# Prepare the three VM disks without administrator rights. Requires Ubuntu WSL.
[CmdletBinding()]
param(
    [string]$VmRoot = 'D:\VMs\AirTraffic-Lab',
    [string]$ImageDir = 'D:\VMs\AirTraffic-K8s\images',
    [string]$SshPublicKeyPath = "$env:USERPROFILE\.ssh\airtraffic-k8s.pub"
)

$ErrorActionPreference = 'Stop'
$imageName = 'noble-server-cloudimg-amd64.img'
$image = Join-Path $ImageDir $imageName
$hashLine = Select-String -LiteralPath (Join-Path $ImageDir 'SHA256SUMS') `
    -Pattern "^([a-fA-F0-9]{64})\s+\*?$([regex]::Escape($imageName))$"
if (-not $hashLine -or (Get-FileHash -LiteralPath $image).Hash -ne $hashLine.Matches[0].Groups[1].Value) {
    throw 'The Ubuntu image does not match SHA256SUMS.'
}
$key = (Get-Content -LiteralPath $SshPublicKeyPath -Raw).Trim()
if ($key -notmatch '^ssh-ed25519 [A-Za-z0-9+/=]+(?: [^\r\n]*)?$') { throw 'Expected an SSH Ed25519 public key.' }

function Invoke-Ubuntu {
    & wsl.exe -d Ubuntu -- @args
    if ($LASTEXITCODE -ne 0) { throw "Ubuntu WSL command failed with exit code $LASTEXITCODE." }
}

$nodes = @(
    @{ Name = 'airtraffic-control-01'; Disk = '40G'; Address = '10.77.10.11'; Uplink = '02:41:4c:4b:01:11'; Lab = '02:41:4c:4b:02:11' },
    @{ Name = 'airtraffic-worker-data-01'; Disk = '60G'; Address = '10.77.10.21'; Uplink = '02:41:4c:4b:01:21'; Lab = '02:41:4c:4b:02:21' },
    @{ Name = 'airtraffic-worker-compute-01'; Disk = '30G'; Address = '10.77.10.22'; Uplink = '02:41:4c:4b:01:22'; Lab = '02:41:4c:4b:02:22' }
)
$imageWsl = (Invoke-Ubuntu wslpath -a -u $image.Replace('\', '/')).Trim()
foreach ($node in $nodes) {
    $dir = Join-Path $VmRoot $node.Name
    if (Test-Path -LiteralPath $dir) { throw "Directory already exists: $dir" }
}
foreach ($node in $nodes) {
    $dir = Join-Path $VmRoot $node.Name
    $null = New-Item -ItemType Directory -Path $dir -Force
    $dirWsl = (Invoke-Ubuntu wslpath -a -u $dir.Replace('\', '/')).Trim()
    $cloudUser = @"
#cloud-config
hostname: $($node.Name)
manage_etc_hosts: true
users:
  - name: airtraffic
    groups: [sudo]
    shell: /bin/bash
    sudo: ALL=(ALL) NOPASSWD:ALL
    lock_passwd: true
    ssh_authorized_keys:
      - $key
ssh_pwauth: false
disable_root: true
growpart:
  mode: auto
  devices: ['/']
resize_rootfs: true
"@
    $cloudMeta = "instance-id: $($node.Name)`nlocal-hostname: $($node.Name)"
    $cloudNet = @"
version: 2
ethernets:
  uplink:
    match: {macaddress: '$($node.Uplink)'}
    set-name: uplink0
    dhcp4: true
    optional: true
  cluster:
    match: {macaddress: '$($node.Lab)'}
    set-name: lab0
    dhcp4: false
    addresses: ['$($node.Address)/24']
"@
    foreach ($file in @{ 'user-data' = $cloudUser; 'meta-data' = $cloudMeta; 'network-config' = $cloudNet }.GetEnumerator()) {
        [IO.File]::WriteAllText((Join-Path $dir $file.Key), ($file.Value -replace "`r`n", "`n") + "`n")
    }
    $layer = "$dirWsl/base-layer.qcow2"
    Invoke-Ubuntu qemu-img create -f qcow2 -F qcow2 -b $imageWsl $layer $node.Disk
    Invoke-Ubuntu qemu-img convert -f qcow2 -O vhdx $layer "$dirWsl/os.vhdx.partial"
    Rename-Item -LiteralPath (Join-Path $dir 'os.vhdx.partial') -NewName 'os.vhdx'
    Remove-Item -LiteralPath (Join-Path $dir 'base-layer.qcow2')
    Invoke-Ubuntu genisoimage -quiet -output "$dirWsl/seed.iso" -volid cidata -joliet -rock `
        "$dirWsl/user-data" "$dirWsl/meta-data" "$dirWsl/network-config"
    Invoke-Ubuntu qemu-img info "$dirWsl/os.vhdx"
}
