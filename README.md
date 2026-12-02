# Polymarket-BigData
 
Use Spark 3.5.1 with Java 17. From the project root, create a Python 3.11 virtual environment (`.venv`) and activate it in your shell.

**Windows PowerShell**

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**Linux, macOS, or WSL (Bash/Zsh)**

```sh
python3.11 -m venv .venv
source .venv/bin/activate
```

With the venv active, install the notebook dependencies.

```sh
python -m pip install requests pymongo pandas pyarrow pyspark==3.5.1 matplotlib
```

The implementation plan gives the matching Scala build and Kafka connector. [Demo runtime](IMPLEMENTATION.md#demo-runtime)
