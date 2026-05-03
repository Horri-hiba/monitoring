#!/bin/bash
# Initialise Ollama et télécharge llama3.2

echo "[OLLAMA] Démarrage..."
ollama serve &
OLLAMA_PID=$!

echo "[OLLAMA] Attente serveur..."
for i in $(seq 1 30); do
    if curl -sf http://localhost:11434/api/tags > /dev/null 2>&1; then
        echo "[OLLAMA]  Serveur prêt!"
        break
    fi
    echo "[OLLAMA] Tentative $i/30..."
    sleep 3
done

echo "[OLLAMA] Pull llama3.2 (2GB, ~5-10 min)..."
ollama pull llama3.2

echo "[OLLAMA]  Modèle prêt"

wait $OLLAMA_PID
