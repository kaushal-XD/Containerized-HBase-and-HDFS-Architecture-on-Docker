Write-Host "Starting Full Workload Suite..." -ForegroundColor Green
New-Item -ItemType Directory -Force -Path "results" | Out-Null

Write-Host "`nRecording pre-workload Docker Stats..." -ForegroundColor Yellow
docker stats --no-stream > results/docker_stats_before.txt

Write-Host "`n--- 1. Running Bulk Write ---" -ForegroundColor Cyan
python scripts/bulk_write.py

Write-Host "`n--- 2. Running Random Read ---" -ForegroundColor Cyan
python scripts/random_read.py

Write-Host "`n--- 3. Running Range Scan ---" -ForegroundColor Cyan
python scripts/range_scan.py

Write-Host "`n--- 4. Running Massive Telecom Write ---" -ForegroundColor Cyan
python scripts/massive_telecom_write.py

Write-Host "`n--- 5. Running Telecom Stress Test ---" -ForegroundColor Cyan
python scripts/telecom_stress_test.py

Write-Host "`nRecording post-workload Docker Stats..." -ForegroundColor Yellow
docker stats --no-stream > results/docker_stats_after.txt

Write-Host "`n--- 6. Generating Performance Charts ---" -ForegroundColor Cyan
python scripts/plot_results.py

Write-Host "`nAll workloads complete! Data saved to /results." -ForegroundColor Green