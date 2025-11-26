# run_pipeline.ps1

Write-Host "☕ Starting Cafe Insights Pipeline..." -ForegroundColor Cyan

# 1. Check Database Connection
Write-Host "`n[1/5] Checking Database Connection..." -ForegroundColor Yellow
python src/db.py
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Database connection failed. Is Docker running?" -ForegroundColor Red
    exit
}

# 2. Ingest Google Reviews
Write-Host "`n[2/5] Ingesting Google Reviews (this may take a minute)..." -ForegroundColor Yellow
python src/ingest_google.py
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Google ingestion failed." -ForegroundColor Red
    exit
}

# 3. Ingest Instagram Posts
Write-Host "`n[3/5] Ingesting Instagram Posts..." -ForegroundColor Yellow
python src/ingest_instagram.py
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Instagram ingestion failed." -ForegroundColor Red
    exit
}

# 4. Cleanse and Enrich Data
Write-Host "`n[4/5] Cleaning and Enriching Data..." -ForegroundColor Yellow
python src/cleanse_enrich.py
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Data processing failed." -ForegroundColor Red
    exit
}

# 5. Launch Dashboard
Write-Host "`n[5/5] 🚀 Launching Dashboard!" -ForegroundColor Green
streamlit run dashboard/app.py