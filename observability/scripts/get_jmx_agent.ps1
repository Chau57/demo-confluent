#Requires -Version 5.1
# Downloads the Prometheus JMX exporter Java agent used by Kafka Connect.
# The SHA-256 below is the digest GitHub publishes for the 1.7.0 release asset.
$ErrorActionPreference = 'Stop'

$version = '1.7.0'
$sha256  = '0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9'
$url     = "https://github.com/prometheus/jmx_exporter/releases/download/$version/jmx_prometheus_javaagent-$version.jar"
$target  = Join-Path $PSScriptRoot '..\jmx\jmx_prometheus_javaagent.jar'

Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $target -TimeoutSec 120
$actual = (Get-FileHash -Algorithm SHA256 -Path $target).Hash.ToLower()
if ($actual -ne $sha256) {
    Remove-Item $target -Force
    throw "Checksum mismatch for $url (got $actual). File removed."
}
Write-Host "JMX exporter agent $version verified: $target"
