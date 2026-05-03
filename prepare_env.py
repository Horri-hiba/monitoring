#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════╗
║           PFE PROJECT — PRÉPARATION ENVIRONNEMENT            ║
║   Lance ce script AVANT start_project.py                     ║
╚══════════════════════════════════════════════════════════════╝
"""

import subprocess
import sys
import os
import shutil
from pathlib import Path

# ── Couleurs terminal ────────────────────────────────────────────────────────
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
BOLD   = "\033[1m"
RESET  = "\033[0m"

def log(msg, color=RESET):     print(f"{color}{msg}{RESET}")
def ok(msg):                   log(f"  ✓ {msg}", GREEN)
def err(msg):                  log(f"  ✗ {msg}", RED)
def warn(msg):                 log(f"  ⚠ {msg}", YELLOW)
def step(msg):                 log(f"\n{'─'*55}\n  {msg}\n{'─'*55}", CYAN + BOLD)

PROJECT_DIR = Path(__file__).parent.resolve()
errors = []

# ════════════════════════════════════════════════════════════════
# 1. VÉRIFICATION DOCKER
# ════════════════════════════════════════════════════════════════
step("ÉTAPE 1 — Vérification Docker")

def check_docker():
    if not shutil.which("docker"):
        err("Docker introuvable ! Lance d'abord :")
        log("    sudo apt update && sudo apt install -y docker.io docker-compose-v2", YELLOW)
        log("    sudo usermod -aG docker $USER && newgrp docker", YELLOW)
        errors.append("Docker non installé")
        return False
    result = subprocess.run(["docker", "info"], capture_output=True)
    if result.returncode != 0:
        err("Docker est installé mais pas démarré !")
        log("    sudo systemctl start docker", YELLOW)
        errors.append("Docker non démarré")
        return False
    ok("Docker est actif")
    # Vérifie docker compose
    result2 = subprocess.run(["docker", "compose", "version"], capture_output=True)
    if result2.returncode == 0:
        ok("Docker Compose v2 disponible")
    else:
        warn("Docker Compose v2 non trouvé — essai avec docker-compose...")
        if not shutil.which("docker-compose"):
            err("Ni 'docker compose' ni 'docker-compose' trouvés")
            errors.append("Docker Compose manquant")
        else:
            ok("docker-compose (v1) trouvé")
    return True

check_docker()

# ════════════════════════════════════════════════════════════════
# 2. VÉRIFICATION FICHIERS DU PROJET
# ════════════════════════════════════════════════════════════════
step("ÉTAPE 2 — Fichiers du projet")

required_files = [
    "docker-compose.yml",
    "docker-compose-batch.yml",
    "vector.toml",
    "send_csv_to_vector.py",
    "spark_batch_iceberg.py",
    "ml_gold_pipeline.py",
    "init_minio_bucket.py",
    "logstash-batch.conf",
    "ollama_init.sh",
    "unzip.sh",
    "email_alerts.py",
    "start_project.py",
]

for f in required_files:
    path = PROJECT_DIR / f
    if path.exists():
        ok(f"{f}")
    else:
        err(f"{f}  ← MANQUANT")
        errors.append(f"Fichier manquant : {f}")

# ════════════════════════════════════════════════════════════════
# 3. DOSSIER DATA
# ════════════════════════════════════════════════════════════════
step("ÉTAPE 3 — Dossier data/")

data_dir = PROJECT_DIR / "data"
if not data_dir.exists():
    data_dir.mkdir()
    warn("Dossier data/ créé (vide) — place tes fichiers CSV FortiGate dedans !")
else:
    csv_files = list(data_dir.rglob("*.csv")) + list(data_dir.rglob("*.zip"))
    if csv_files:
        ok(f"data/ trouvé avec {len(csv_files)} fichier(s) de données")
        for f in csv_files[:5]:
            log(f"     • {f.name}", CYAN)
        if len(csv_files) > 5:
            log(f"     ... et {len(csv_files)-5} autres", CYAN)
    else:
        warn("Dossier data/ existe mais est VIDE")
        warn("→ Place tes fichiers CSV ou ZIP FortiGate dans le dossier data/")

# ════════════════════════════════════════════════════════════════
# 4. DOSSIER SPARK-JARS
# ════════════════════════════════════════════════════════════════
step("ÉTAPE 4 — JARs Spark")

spark_jars_dir = PROJECT_DIR / "spark-jars"
required_jars = [
    "iceberg-spark-runtime-3.5_2.12-1.5.0.jar",
    "spark-sql-kafka-0-10_2.12-3.5.3.jar",
    "spark-token-provider-kafka-0-10_2.12-3.5.3.jar",
    "kafka-clients-3.4.1.jar",
    "bundle-2.21.1.jar",
    "hadoop-aws-3.3.4.jar",
    "aws-java-sdk-bundle-1.12.262.jar",
    "commons-pool2-2.11.1.jar",
]

if not spark_jars_dir.exists():
    spark_jars_dir.mkdir()
    err("Dossier spark-jars/ créé mais VIDE")
    errors.append("spark-jars/ vide")
else:
    missing_jars = []
    for jar in required_jars:
        jar_path = spark_jars_dir / jar
        if jar_path.exists():
            size_mb = jar_path.stat().st_size / (1024*1024)
            ok(f"{jar}  ({size_mb:.1f} MB)")
        else:
            err(f"{jar}  ← MANQUANT")
            missing_jars.append(jar)
    
    if missing_jars:
        errors.append(f"{len(missing_jars)} JARs Spark manquants")
        log("\n  Pour télécharger les JARs manquants :", YELLOW)
        log("  cd spark-jars", YELLOW)
        base = "https://repo1.maven.org/maven2"
        urls = {
            "iceberg-spark-runtime-3.5_2.12-1.5.0.jar": f"{base}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.0/iceberg-spark-runtime-3.5_2.12-1.5.0.jar",
            "spark-sql-kafka-0-10_2.12-3.5.3.jar": f"{base}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar",
            "spark-token-provider-kafka-0-10_2.12-3.5.3.jar": f"{base}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar",
            "kafka-clients-3.4.1.jar": f"{base}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
            "bundle-2.21.1.jar": f"{base}/software/amazon/awssdk/bundle/2.21.1/bundle-2.21.1.jar",
            "hadoop-aws-3.3.4.jar": f"{base}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar",
            "aws-java-sdk-bundle-1.12.262.jar": f"{base}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar",
            "commons-pool2-2.11.1.jar": f"{base}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
        }
        for jar in missing_jars:
            if jar in urls:
                log(f"  wget {urls[jar]}", YELLOW)

# ════════════════════════════════════════════════════════════════
# 5. DOSSIER TRINO CATALOG
# ════════════════════════════════════════════════════════════════
step("ÉTAPE 5 — Trino catalog")

trino_dir = PROJECT_DIR / "trino" / "catalog"
iceberg_props = trino_dir / "iceberg.properties"

if not trino_dir.exists():
    trino_dir.mkdir(parents=True)
    log("  Dossier trino/catalog/ créé", GREEN)

if not iceberg_props.exists():
    content = """\
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://iceberg-rest:8181
iceberg.rest-catalog.warehouse=s3://iceberg/
fs.native-s3.enabled=true
s3.endpoint=http://minio1:9000
s3.aws-access-key=minioadmin
s3.aws-secret-key=minioadmin
s3.path-style-access=true
s3.region=us-east-1
"""
    iceberg_props.write_text(content)
    ok("trino/catalog/iceberg.properties créé automatiquement")
else:
    ok("trino/catalog/iceberg.properties existe déjà")

# ════════════════════════════════════════════════════════════════
# 6. PERMISSIONS SCRIPTS SHELL
# ════════════════════════════════════════════════════════════════
step("ÉTAPE 6 — Permissions scripts .sh")

shell_scripts = ["ollama_init.sh", "unzip.sh", "logstash.sh"]
for script in shell_scripts:
    path = PROJECT_DIR / script
    if path.exists():
        os.chmod(path, 0o755)
        ok(f"{script}  → chmod +x appliqué")
    else:
        warn(f"{script} non trouvé (ignoré)")

# ════════════════════════════════════════════════════════════════
# 7. VÉRIFICATION RÉSEAU DOCKER (batch-net)
# ════════════════════════════════════════════════════════════════
step("ÉTAPE 7 — Réseau Docker batch-net")

result = subprocess.run(
    ["docker", "network", "ls", "--filter", "name=test-pfe_batch-net", "--format", "{{.Name}}"],
    capture_output=True, text=True
)
if "test-pfe_batch-net" in result.stdout:
    ok("Réseau test-pfe_batch-net existe déjà")
else:
    warn("Réseau test-pfe_batch-net absent — il sera créé au premier lancement de docker-compose-batch.yml")
    log("  → C'est normal si tu lances le projet pour la première fois", CYAN)

# ════════════════════════════════════════════════════════════════
# BILAN FINAL
# ════════════════════════════════════════════════════════════════
print(f"\n{'═'*55}")
if not errors:
    log("  ENVIRONNEMENT PRÊT — tu peux lancer :", GREEN + BOLD)
    log(f"\n    python3 start_project.py\n", GREEN + BOLD)
else:
    log(f"  {len(errors)} PROBLÈME(S) À CORRIGER AVANT DE LANCER :", RED + BOLD)
    for e in errors:
        log(f"    • {e}", RED)
    log("\n  Corrige les erreurs ci-dessus puis relance ce script.", YELLOW)
print(f"{'═'*55}\n")
