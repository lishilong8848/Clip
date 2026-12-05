$ErrorActionPreference = 'Stop'

$domain = 'dt.sjhl.online'
$port = 18443
$base = Split-Path -Parent $PSScriptRoot
$caddyfile = [IO.File]::ReadAllText((Join-Path $base 'Caddyfile'))
$certificateEntry = [regex]::Match($caddyfile,
    '(?m)^[ \t]+tls[ \t]+"?C:/ai/lighthouse-https/((?:status/acme/installed/[A-Fa-f0-9]{40}/)?fullchain\.pem)"?[ \t]')
if (!$certificateEntry.Success) { throw 'Lighthouse TLS certificate path could not be determined.' }
$certificatePath = Join-Path $base $certificateEntry.Groups[1].Value
$pem = [IO.File]::ReadAllText($certificatePath)
$leaf = [regex]::Match($pem, '-----BEGIN CERTIFICATE-----([\s\S]*?)-----END CERTIFICATE-----')
if (!$leaf.Success) { throw 'Lighthouse TLS certificate could not be read.' }
$certificate = [Security.Cryptography.X509Certificates.X509Certificate2]::new(
    [Convert]::FromBase64String($leaf.Groups[1].Value)
)

$servingCurrent = $false
$tcp = [Net.Sockets.TcpClient]::new()
try {
    if (!$tcp.ConnectAsync('127.0.0.1', $port).Wait(5000)) { throw 'Lighthouse TLS probe timed out.' }
    $tls = [Net.Security.SslStream]::new($tcp.GetStream(), $false)
    try {
        $tls.ReadTimeout = 5000
        $tls.WriteTimeout = 5000
        $tls.AuthenticateAsClient($domain)
        $served = [Security.Cryptography.X509Certificates.X509Certificate2]::new($tls.RemoteCertificate)
        try { $servingCurrent = $served.Thumbprint -eq $certificate.Thumbprint }
        finally { $served.Dispose() }
    } finally {
        $tls.Dispose()
    }
} catch {
    $servingCurrent = $false
} finally {
    $tcp.Dispose()
}

$taskInfo = $null
$renewal = $null
$stateFile = Join-Path $PSScriptRoot 'renewal-result.json'
if (Test-Path -LiteralPath $stateFile -PathType Leaf) {
    try {
        $renewal = Get-Content -LiteralPath $stateFile -Raw | ConvertFrom-Json
        $scheduler = New-Object -ComObject Schedule.Service
        $scheduler.Connect()
        $taskInfo = $scheduler.GetFolder('\').GetTask('Lighthouse-CertRenew-18443')
    } catch {
        $taskInfo = $null
    }
}
$enabled = $null -ne $taskInfo -and $taskInfo.Enabled -and
    [string]$renewal.installed_thumbprint -eq $certificate.Thumbprint
$latestOk = $enabled -and $renewal.ok -eq $true -and
    [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() - [long]$renewal.checked_at -le 36 * 3600
$nextCheck = if ($enabled) { ([DateTime]$taskInfo.NextRunTime).ToString('yyyy-MM-dd HH:mm') } else { '' }

$status = [ordered]@{
    version = 1
    domain = $domain
    issuer = $certificate.Issuer
    checked_at = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    not_before = ([DateTimeOffset]$certificate.NotBefore).ToUnixTimeSeconds()
    not_after = ([DateTimeOffset]$certificate.NotAfter).ToUnixTimeSeconds()
    renewal = [ordered]@{
        enabled = [bool]$enabled
        last_check_ok = [bool]$latestOk
        serving_current = $servingCurrent
        next_check = $nextCheck
        next_renewal_at = 0
    }
}
$certificate.Dispose()

$destination = Join-Path $PSScriptRoot 'certificate.json'
$temporary = Join-Path $PSScriptRoot ([IO.Path]::GetRandomFileName())
try {
    [IO.File]::WriteAllText($temporary, ($status | ConvertTo-Json -Depth 3 -Compress), [Text.UTF8Encoding]::new($false))
    if ([IO.File]::Exists($destination)) {
        [IO.File]::Replace($temporary, $destination, [NullString]::Value)
    } else {
        [IO.File]::Move($temporary, $destination)
    }
} finally {
    if ([IO.File]::Exists($temporary)) { [IO.File]::Delete($temporary) }
}
