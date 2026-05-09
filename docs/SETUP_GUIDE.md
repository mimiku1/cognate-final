# Environment Setup Guide (Windows 10/11)

Complete step-by-step guide to set up your development environment from scratch.

## 1. Python 3.13

1. Download from [python.org/downloads](https://python.org/downloads)
2. During install: **check "Add Python to PATH"**
3. Verify installation:
   ```bash
   python --version
   # Should show: Python 3.13.x
   ```

## 2. Java JDK 11

1. Download Temurin JDK 11 from [adoptium.net](https://adoptium.net)
2. Run installer with default settings
3. Set environment variable:
   ```
   JAVA_HOME = C:\Program Files\Eclipse Adoptium\jdk-11.x.x.x-hotspot
   ```
4. Add to PATH: `%JAVA_HOME%\bin`
5. Verify:
   ```bash
   java -version
   ```

## 3. Apache Spark 3.5

1. Download `spark-3.5.0-bin-hadoop3.tgz` from [spark.apache.org/downloads](https://spark.apache.org/downloads)
2. Extract to `C:\spark` (final path: `C:\spark\bin` should exist)
3. Set environment variables:
   ```
   SPARK_HOME = C:\spark
   ```
4. Add to PATH: `%SPARK_HOME%\bin`
5. Verify:
   ```bash
   spark-submit --version
   ```

## 4. winutils (Required for Spark on Windows)

1. Download `winutils.exe` for Hadoop 3 from:
   [github.com/cdarlint/winutils](https://github.com/cdarlint/winutils/tree/master/hadoop-3.3.5/bin)
2. Create folder: `C:\hadoop\bin`
3. Place `winutils.exe` inside `C:\hadoop\bin`
4. Set environment variable:
   ```
   HADOOP_HOME = C:\hadoop
   ```
5. Add to PATH: `%HADOOP_HOME%\bin`

## 5. How to Set Windows Environment Variables

1. Press `Start` -> Search "Environment Variables"
2. Click "Edit the system environment variables"
3. Click "Environment Variables" button
4. Under "System variables":
   - Click **New** for each new variable
5. Under **PATH**:
   - Click Edit -> New -> paste the value

## 6. PostgreSQL

1. Download from [postgresql.org/download/windows](https://postgresql.org/download/windows)
2. Install with default settings
3. **Remember the postgres user password**
4. After install, open pgAdmin 4
5. Create the database:
   - Right-click Databases -> Create -> Database
   - Name: `diabetes_db`
   - Click Save
6. Run the setup script:
   - Select `diabetes_db`
   - Tools -> Query Tool
   - Paste contents of `storage/05_postgres_setup.sql`
   - Run (F5)

## 7. MongoDB Community Edition

1. Download from [mongodb.com/try/download/community](https://mongodb.com/try/download/community)
2. Install with default settings (installs as Windows Service)
3. Verify it's running:
   - Press `Win+R` -> type `services.msc`
   - Look for "MongoDB Server"
   - If not running: right-click -> Start

## 8. VSCode (Recommended)

1. Download from [code.visualstudio.com](https://code.visualstudio.com)
2. Install the Python extension (`ms-python.python`)
3. Open the project folder:
   - File -> Open Folder -> select `diabetes-bigdata`

## 9. Install Python Packages

In VSCode terminal:

```bash
cd diabetes-bigdata
pip install -r requirements.txt
```

### Package Versions (Python 3.13 Compatible)

| Package | Version |
|---------|---------|
| pyspark | 3.5.3 |
| pandas | 2.2.3 |
| numpy | 2.1.3 |
| pyarrow | 18.1.0 |
| psycopg2-binary | 2.9.10 |
| pymongo | 4.10.1 |
| python-dotenv | 1.0.1 |

## 10. Environment Variables Summary

| Variable | Example Value |
|----------|---------------|
| JAVA_HOME | `C:\Program Files\Eclipse Adoptium\jdk-11.0.21.9-hotspot` |
| SPARK_HOME | `C:\spark` |
| HADOOP_HOME | `C:\hadoop` |
| PATH (add) | `%JAVA_HOME%\bin` |
| PATH (add) | `%SPARK_HOME%\bin` |
| PATH (add) | `%HADOOP_HOME%\bin` |

## 11. Verify Setup

After completing all steps, run the connection test:

```bash
cd diabetes-bigdata
python 00_test_connections.py
```

Expected output:
```
PostgreSQL: PASSED
MongoDB: PASSED
PySpark: PASSED
Data Files: PASSED

All connection tests passed!
```

## Troubleshooting

### Spark "Could not find or load main class"
- Ensure `SPARK_HOME` points to the correct directory
- Verify `%SPARK_HOME%\bin` is in PATH
- Restart terminal after setting environment variables

### PostgreSQL "password authentication failed"
- Reset password in pgAdmin: right-click postgres user -> Properties -> Definition
- Update `.env` file with correct password

### MongoDB "Connection refused"
- Start MongoDB service: `net start MongoDB`
- Or via Services: right-click MongoDB Server -> Start

### Python "No module named 'pyspark'"
- Install dependencies: `pip install -r requirements.txt`
- Verify pip is using Python 3.13: `pip --version`
