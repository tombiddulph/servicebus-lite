param(
    [Parameter(Mandatory)]
    [ValidateSet('win-x64', 'win-arm64', 'osx-arm64')]
    [string] $Rid
)

$ErrorActionPreference = 'Stop'
$sdk = (Get-Content "$PSScriptRoot/../../global.json" -Raw | ConvertFrom-Json).sdk.version
if ((dotnet --version) -ne $sdk) { throw "Expected .NET SDK $sdk" }

$os, $arch = $Rid.Split('-')
if (($os -eq 'win' -and !$IsWindows) -or ($os -eq 'osx' -and !$IsMacOS) -or
    [Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString() -ne $arch) {
    throw "Expected a native $Rid runner"
}
# archive.cs also checks the RID and architecture of the actual .NET process.
if ($IsMacOS) {
    $sdkPath = xcrun --sdk macosx --show-sdk-path
    if ($LASTEXITCODE -ne 0 -or !(Test-Path -LiteralPath $sdkPath)) { throw 'Missing macOS SDK' }
    $triple = xcrun --sdk macosx clang -dumpmachine
    if ($LASTEXITCODE -ne 0 -or $triple -notlike 'arm64-apple-*') { throw "Expected Apple Silicon clang, got $triple" }
    Write-Host "$Rid SDK $sdkPath, clang $triple"
    exit 0
}

$vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
$toolset = & $vswhere -products '*' -property installationPath | ForEach-Object {
    Get-ChildItem "$_\VC\Tools\MSVC\*\bin\Host$arch\$arch\cl.exe" -ErrorAction SilentlyContinue
} | Where-Object { Test-Path "$($_.DirectoryName)\link.exe" } | Select-Object -First 1
if (!$toolset) { throw "Missing native MSVC compiler and linker for $arch" }

$kits = (Get-ItemProperty 'HKLM:\SOFTWARE\Microsoft\Windows Kits\Installed Roots').KitsRoot10
$kit = Get-ChildItem "$kits\Lib" -Directory | Where-Object {
    (Test-Path "$($_.FullName)\um\$arch\kernel32.lib") -and
    (Test-Path "$($_.FullName)\ucrt\$arch\ucrt.lib") -and
    (Test-Path "$kits\Include\$($_.Name)\um\windows.h")
} | Sort-Object Name -Descending | Select-Object -First 1
if (!$kit) { throw "Missing Windows SDK headers or libraries for $arch" }
Write-Host "$Rid MSVC $($toolset.FullName), Windows SDK $($kit.Name)"
