# NEXUS · Sistema Dual 142857 + 2π

Dashboard web en tiempo real para el sistema dual BTC/ETH.

## Archivos

| Archivo | Rol |
|---|---|
| `app.py` | Backend FastAPI + HTML embebido completo |
| `requirements.txt` | Dependencias Python |
| `Procfile` | Comando de inicio para Render |

## Deploy en Render (gratis)

1. Sube los 3 archivos a un repositorio GitHub (público o privado)
2. Ve a [render.com](https://render.com) → **New → Web Service**
3. Conecta tu repositorio
4. Render detecta automáticamente el `Procfile`; verifica:
   - **Build Command:** `pip install -r requirements.txt`
   - **Start Command:** `uvicorn app:app --host 0.0.0.0 --port $PORT`
   - **Runtime:** Python 3
5. Haz clic en **Deploy**

La URL pública estará disponible en ~2 minutos.

## Correr localmente

```bash
pip install -r requirements.txt
python app.py
# Abre http://localhost:8000
```

## Cómo funciona

- `app.py` conecta simultáneamente a:
  - `wss://stream.binance.com` → ticker y trades BTC
  - `wss://stream.bybit.com` → ticker y trades ETH
  - Google News RSS → sentimiento de noticias (cada 3 min)
- Cada tick procesa las señales 142857 y 2π y hace broadcast por WebSocket a todos los navegadores conectados
- Los CSVs se siguen generando en el mismo directorio

## Sistema matemático

| Sistema | Activo | Exchange | Dígitos / Pesos |
|---|---|---|---|
| 142857 | BTC | Binance | [1,4,2,8,5,7] / 27 |
| 2π | ETH | Bybit | [3,1,4,1,5,9] / 23 |

**Resonancia:** señal más fuerte — ambos sistemas coinciden en dirección al mismo tiempo.
