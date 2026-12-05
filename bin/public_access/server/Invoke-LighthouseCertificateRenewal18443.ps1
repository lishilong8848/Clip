param([switch]$ForceRenewal, [switch]$Staging)

$ErrorActionPreference = 'Stop'
$domain = 'dt.sjhl.online'
$base = Split-Path -Parent $PSScriptRoot
$work = Join-Path $PSScriptRoot 'acme'
$caddy = Join-Path $base 'caddy.exe'
$caddyFile = Join-Path $base 'Caddyfile'
$lego = Join-Path $work 'lego.exe'
$accountFile = Join-Path $work 'dns-account.json'
$stateFile = Join-Path $PSScriptRoot 'renewal-result.json'
$task = 'Lighthouse-Https-18443'

function Write-RenewalResult([bool]$ok, [string]$thumbprint) {
    $value = @{
        checked_at = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        ok = $ok
        installed_thumbprint = $thumbprint
    }
    $pending = Join-Path $PSScriptRoot ([IO.Path]::GetRandomFileName())
    try {
        [IO.File]::WriteAllText($pending, ($value | ConvertTo-Json -Compress))
        if ([IO.File]::Exists($stateFile)) {
            [IO.File]::Replace($pending, $stateFile, [NullString]::Value)
        } else {
            [IO.File]::Move($pending, $stateFile)
        }
    } finally {
        if ([IO.File]::Exists($pending)) { [IO.File]::Delete($pending) }
    }
}

function Read-LiveThumbprint {
    $tcp = [Net.Sockets.TcpClient]::new()
    try {
        if (!$tcp.ConnectAsync('127.0.0.1', 18443).Wait(1600)) { return '' }
        $ssl = [Net.Security.SslStream]::new($tcp.GetStream(), $false)
        try {
            $ssl.ReadTimeout = 2500
            $ssl.WriteTimeout = 2500
            $ssl.AuthenticateAsClient($domain)
            $cert = [Security.Cryptography.X509Certificates.X509Certificate2]::new($ssl.RemoteCertificate)
            try {
                $newline = [string][char]13 + [char]10
                $request = @('GET /api/health HTTP/1.1', "Host: ${domain}:18443", 'Connection: close', '', '') -join $newline
                $bytes = [Text.Encoding]::ASCII.GetBytes($request)
                $ssl.Write($bytes, 0, $bytes.Length)
                $reader = [IO.StreamReader]::new($ssl)
                try {
                    if ($reader.ReadLine() -match '^HTTP/1\.[01] 200 ') { return $cert.Thumbprint }
                    return ''
                } finally { $reader.Dispose() }
            } finally { $cert.Dispose() }
        } finally { $ssl.Dispose() }
    } catch {
        return ''
    } finally { $tcp.Dispose() }
}

function Restart-DedicatedHttps([string]$expected) {
    $listener = Get-NetTCPConnection -State Listen -LocalPort 18443 -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($listener) {
        $process = Get-Process -Id $listener.OwningProcess -ErrorAction Stop
        if ($process.Path -ne $caddy) { throw 'Unexpected process on the dedicated HTTPS port.' }
        & schtasks.exe /End /TN $task | Out-Null
        if ($LASTEXITCODE -ne 0 -or !$process.WaitForExit(5000)) { throw 'Dedicated HTTPS process did not stop.' }
    }
    & schtasks.exe /Run /TN $task | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Dedicated HTTPS process did not start.' }
    for ($attempt = 0; $attempt -lt 25; $attempt++) {
        if ((Read-LiveThumbprint) -eq $expected) { return }
        Start-Sleep -Milliseconds 250
    }
    throw 'The expected certificate and Lighthouse health response were not served.'
}

function Read-LeafCertificate([string]$path) {
    $pem = [regex]::Match([IO.File]::ReadAllText($path), '-----BEGIN CERTIFICATE-----([\s\S]*?)-----END CERTIFICATE-----')
    if (!$pem.Success) { throw 'Missing ACME leaf certificate.' }
    return [Security.Cryptography.X509Certificates.X509Certificate2]::new([Convert]::FromBase64String($pem.Groups[1].Value))
}

if (!(Test-Path -LiteralPath $accountFile -PathType Leaf) -or !(Test-Path -LiteralPath $lego -PathType Leaf)) {
    throw 'The dedicated ACME client and account must be staged first.'
}
$lock = [IO.File]::Open((Join-Path $work 'renewal.lock'), 'OpenOrCreate', 'ReadWrite', 'None')
try {
    $directory = 'https://acme-v02.api.letsencrypt.org/directory'
    $store = Join-Path $work 'production'
    if ($Staging) {
        $directory = 'https://acme-staging-v02.api.letsencrypt.org/directory'
        $store = Join-Path $work 'staging'
    }
    $material = Join-Path $store "certificates\$domain"
    $legoArgs = @('run', '--server', $directory, '--path', $store, '--dns', 'acmedns',
        '--dns.resolvers', '119.29.29.29:53', '--dns.resolvers', '1.1.1.1:53',
        '--domains', $domain, '--accept-tos', '--force-cert-domains')
    if ($ForceRenewal) { $legoArgs += @('--renew-force', '--no-random-sleep') }
    $env:ACME_DNS_API_BASE = 'https://auth.acme-dns.io'
    $env:ACME_DNS_STORAGE_PATH = $accountFile
    $clientLog = Join-Path $work 'last-acme-check.log'
    try {
        $ErrorActionPreference = 'Continue'
        & $lego @legoArgs *> $clientLog
        $clientExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = 'Stop'
        Remove-Item Env:ACME_DNS_API_BASE, Env:ACME_DNS_STORAGE_PATH -ErrorAction SilentlyContinue
    }
    if ($clientExit -ne 0) { throw "ACME check failed (exit $clientExit). See the restricted client log." }

    $cert = Read-LeafCertificate "$material.crt"
    try {
        if ($cert.GetNameInfo([Security.Cryptography.X509Certificates.X509NameType]::DnsName, $false) -ne $domain -or
                $cert.NotAfter -le (Get-Date).AddDays(7) -or $cert.NotBefore -gt (Get-Date)) {
            throw 'The issued certificate does not match the dedicated hostname or validity requirements.'
        }
        $thumbprint = $cert.Thumbprint
        if ($Staging) {
            [pscustomobject]@{ environment = 'staging'; thumbprint = $thumbprint; expires = $cert.NotAfter }
            return
        }
    } finally { $cert.Dispose() }

    $previous = Read-LiveThumbprint
    if (!$previous) { throw 'Lighthouse HTTPS health could not be verified before activation.' }
    if ($previous -ne $thumbprint) {
        $version = Join-Path $work "installed\$thumbprint"
        [void][IO.Directory]::CreateDirectory($version)
        $chain = Join-Path $version 'fullchain.pem'
        $key = Join-Path $version 'privkey.pem'
        [IO.File]::Copy("$material.crt", $chain, $true)
        [IO.File]::Copy("$material.key", $key, $true)
        $original = [IO.File]::ReadAllText($caddyFile)
        $tls = '(?m)^([ \t]+)tls[ \t]+"?C:/ai/lighthouse-https/(?:status/acme/installed/[A-Fa-f0-9]{40}/)?fullchain\.pem"?[ \t]+"?C:/ai/lighthouse-https/(?:status/acme/installed/[A-Fa-f0-9]{40}/)?privkey\.pem"?[ \t]*\r?$'
        if ([regex]::Matches($original, $tls).Count -ne 1) { throw 'Dedicated Caddy TLS configuration changed.' }
        $config = [regex]::Replace($original, $tls, { param($m) $m.Groups[1].Value + 'tls "' + $chain.Replace('\','/') + '" "' + $key.Replace('\','/') + '"' })
        $staged = Join-Path $base 'Caddyfile.renewal-next'
        $backup = Join-Path $base 'Caddyfile.before-automatic-renewal'
        [IO.File]::WriteAllText($staged, $config, [Text.UTF8Encoding]::new($false))
        try {
            $ErrorActionPreference = 'Continue'
            & $caddy validate --adapter caddyfile --config $staged *> (Join-Path $work 'last-caddy-validation.log')
            $validationExit = $LASTEXITCODE
        } finally { $ErrorActionPreference = 'Stop' }
        if ($validationExit -ne 0) { throw 'New dedicated TLS configuration did not pass validation.' }
        $initial = Join-Path $base 'Caddyfile.before-first-managed-certificate'
        if (!(Test-Path -LiteralPath $initial)) { [IO.File]::Copy($caddyFile, $initial) }
        [IO.File]::Replace($staged, $caddyFile, $backup)
        try {
            Restart-DedicatedHttps $thumbprint
        } catch {
            [IO.File]::Copy($backup, $caddyFile, $true)
            Restart-DedicatedHttps $previous
            throw
        }
    }
    Write-RenewalResult $true $thumbprint
    [pscustomobject]@{ environment = 'production'; previous_thumbprint = $previous; thumbprint = $thumbprint }
} catch {
    if (!$Staging) {
        $last = if (Test-Path -LiteralPath $stateFile) { Get-Content -LiteralPath $stateFile -Raw | ConvertFrom-Json }
        Write-RenewalResult $false ([string]$last.installed_thumbprint)
    }
    throw
} finally {
    $lock.Dispose()
    if (!$Staging) { & (Join-Path $PSScriptRoot 'Write-LighthouseCertificateStatus18443.ps1') }
}
