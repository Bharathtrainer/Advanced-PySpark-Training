$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
docker info | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Start Docker Desktop first.' }
docker run --rm -d --name employee-dashboard --memory=3g --cpus=4 -p 127.0.0.1:8501:8501 -p 127.0.0.1:4042:4040 -v "${PSScriptRoot}:/home/jovyan/dashboard" quay.io/jupyter/pyspark-notebook:latest bash -lc 'pip install streamlit plotly && streamlit run /home/jovyan/dashboard/app.py --server.address=0.0.0.0 --server.port=8501 --server.headless=true'
if ($LASTEXITCODE -ne 0) { throw 'Docker launch failed.' }
Write-Host 'Dashboard: http://localhost:8501'
Write-Host 'Spark UI: http://localhost:4042/jobs/'
docker logs -f employee-dashboard
