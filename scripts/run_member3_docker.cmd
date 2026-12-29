@echo off
setlocal
pushd "%~dp0.."
if not defined CBOUT set "CBOUT=%USERPROFILE%\Documents\CareBridge_Member3_Results"
if not exist "%CBOUT%" mkdir "%CBOUT%"
docker run --rm --user 0:0 -v "%CD%:/work:ro" -v "%CBOUT%:/results" -v carebridge-day08-ivy:/tmp/ivy -w /work --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.1-java21-python3 --master local[4] --driver-memory 2g --packages io.delta:delta-spark_2.13:4.2.0 --conf spark.jars.ivy=/tmp/ivy --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --conf spark.sql.warehouse.dir=/tmp/warehouse /work/run_member3.py --output-root /results/lakehouse --reports /results/reports %*
set "RC=%ERRORLEVEL%"
popd
exit /b %RC%
