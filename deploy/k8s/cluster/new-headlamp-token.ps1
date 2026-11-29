[CmdletBinding()]
param(
    [string]$Kubeconfig,
    [string]$Context
)

$ErrorActionPreference = 'Stop'

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$kubectl = Join-Path $repoRoot 'deploy\k8s\local\bin\kubectl.exe'
if (-not $Kubeconfig) {
    $Kubeconfig = Join-Path $repoRoot 'deploy\k8s\local\airtraffic-lab\airtraffic-lab.conf'
    if (-not (Test-Path -LiteralPath $Kubeconfig)) {
        $Kubeconfig = Join-Path $repoRoot 'deploy\k8s\local\admin.conf'
    }
}

if (-not (Test-Path -LiteralPath $kubectl) -or -not (Test-Path -LiteralPath $kubeconfig)) {
    throw 'Local kubectl or private kubeconfig is missing.'
}

$kubeArgs = @('--kubeconfig', $Kubeconfig)
if ($Context) { $kubeArgs += @('--context', $Context) }
$token = & $kubectl @kubeArgs -n headlamp create token headlamp-login-admin --duration=8h
if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($token)) {
    throw 'Could not create a Headlamp login token.'
}

Set-Clipboard -Value $token
Remove-Variable token
Write-Host 'Headlamp login token copied to clipboard (valid for up to 8 hours).'
