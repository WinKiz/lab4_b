param(
    [ValidateSet('broker', 'check', 'measure')]
    [string] $Mode = 'check',
    [int] $Port = 1111
)

$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if ($Mode -eq 'broker') {
        javac --release 21 -encoding UTF-8 -d target/broker broker/Main.java broker/LkBroker.java
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        java -cp target/broker ru.bgpu.l3.Main $Port
    } else {
        $sources = Get-ChildItem src/main/java -Recurse -Filter '*.java' | ForEach-Object FullName
        javac --release 21 -encoding UTF-8 -d target/classes $sources
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $options = @()
        if ($Mode -eq 'measure') { $options += '--measure' }
        java -cp target/classes ru.winkiz.lab4.Main localhost $Port @options
    }
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
