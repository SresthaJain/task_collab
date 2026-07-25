import subprocess
import sys

PYTHON = sys.executable

print("=" * 50)
print("Running Bronze Layer")
print("=" * 50)

subprocess.run([PYTHON, "bronze.py"], check=True)

print("=" * 50)
print("Running Silver Layer")
print("=" * 50)

subprocess.run([PYTHON, "silver1.py"], check=True)

print("=" * 50)
print("Running Gold Layer")
print("=" * 50)

subprocess.run([PYTHON, "gold.py"], check=True)


print("=" * 50)
print("Pipeline Completed Successfully")
print("=" * 50)