param(
    [Parameter(Mandatory=$true)]
    [string]$Version,
    [string]$Note = "ปรับปรุงประสิทธิภาพและแก้ไขบั๊กทั่วไป"
)

$ver = $Version.TrimStart("v", "V")
$tag = "v$ver"
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$appFile = Join-Path (Get-Location) "jhcis_to_ehp_app.py"

if (Test-Path $appFile) {
    $code = [System.IO.File]::ReadAllText($appFile, [System.Text.Encoding]::UTF8)
    $updated = [regex]::Replace($code, 'APP_VERSION\s*=\s*"[^"]+"', "APP_VERSION = `"$ver`"", 1)
    [System.IO.File]::WriteAllText($appFile, $updated, $utf8NoBom)
    Write-Host "[OK] ตั้งค่า APP_VERSION = $ver เรียบร้อย" -ForegroundColor Green
}

git add -A
$changes = git status --porcelain
if ($changes) {
    git commit -m "$Note"
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

git tag -f $tag -m "$Note"
git push -u origin main
if ($LASTEXITCODE -ne 0) { Write-Host "[ERROR] Push branch main ไม่สำเร็จ" -ForegroundColor Red; exit 1 }

git push -f origin $tag
if ($LASTEXITCODE -ne 0) { Write-Host "[ERROR] Push tag $tag ไม่สำเร็จ" -ForegroundColor Red; exit 1 }

Write-Host "`n[DONE] ยิง $tag ขึ้น GitHub สำเร็จ! กำลัง Build .exe บน GitHub Actions อัตโนมัติ" -ForegroundColor Cyan