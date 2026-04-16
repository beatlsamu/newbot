"""
╔══════════════════════════════════════════════════════════════════╗
║   NEXUS — SISTEMA DUAL: 142857 (BTC/Binance) + 2π (ETH/Bybit) ║
║   FastAPI web server · deployable en Render                     ║
╚══════════════════════════════════════════════════════════════════╝
"""

import asyncio
import csv
import json
import math
import os
import sys
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime
from html import unescape
from pathlib import Path
from typing import Set
from urllib.parse import quote_plus
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

# ── Auto-install ──────────────────────────────────────────────────────────────
def _pip(pkg):
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", pkg, "-q"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

for _p in ["websockets", "fastapi", "uvicorn"]:
    try:
        __import__(_p)
    except ImportError:
        print(f"[setup] instalando {_p}…")
        _pip(_p)

import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

# ── Rutas CSV ─────────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).parent
ARCHIVOS = {
    "btc_mercado": BASE_DIR / "btc_142857_mercado.csv",
    "btc_senales": BASE_DIR / "btc_142857_senales.csv",
    "eth_mercado": BASE_DIR / "eth_2pi_mercado.csv",
    "eth_senales": BASE_DIR / "eth_2pi_senales.csv",
    "noticias":    BASE_DIR / "noticias.csv",
    "resonancia":  BASE_DIR / "resonancia.csv",
    "sesiones":    BASE_DIR / "sesiones.csv",
}
CABECERAS = {
    "btc_mercado": ["timestamp","precio","cambio_pct","high24","low24","vol24_btc",
                    "trades24","bid","ask","spread","osc_142857","fase_digit",
                    "fase_nombre","senal","fuerza","buy_pct","sell_pct",
                    "r1","r2","r3","s1","s2","s3","tick"],
    "btc_senales": ["timestamp","senal_anterior","senal_nueva","fuerza","precio",
                    "osc_142857","fase_digit","fase_nombre","buy_pct","duracion_seg"],
    "eth_mercado": ["timestamp","precio","cambio_pct","high24","low24","vol24_eth",
                    "bid","ask","spread","osc_pi","fase_2pi_rad","fase_2pi_deg",
                    "cuadrante","sin_fase","cos_fase","vel_angular","senal","fuerza",
                    "buy_pct","sell_pct",
                    "nivel_pi6","nivel_pi4","nivel_pi3","nivel_pi2","nivel_2pi3","nivel_pi","tick"],
    "eth_senales": ["timestamp","senal_anterior","senal_nueva","fuerza","precio",
                    "osc_pi","fase_2pi_deg","cuadrante","sin_fase","buy_pct","duracion_seg"],
    "noticias":    ["timestamp","senal_noticias","score","confianza","fuentes",
                    "titulos","resumen"],
    "resonancia":  ["timestamp","precio_btc","precio_eth","senal_btc","senal_eth",
                    "osc_142857","osc_pi","tipo_resonancia","fuerza_combinada",
                    "buy_pct_btc","buy_pct_eth","notas"],
    "sesiones":    ["inicio","fin","duracion_min","ticks_btc","ticks_eth",
                    "precio_btc_inicio","precio_btc_fin","var_btc_pct",
                    "precio_eth_inicio","precio_eth_fin","var_eth_pct",
                    "senales_compra_btc","senales_venta_btc",
                    "senales_compra_eth","senales_venta_eth",
                    "eventos_resonancia","registros_btc","registros_eth"],
}

def init_csvs():
    for key, ruta in ARCHIVOS.items():
        if not ruta.exists():
            with open(ruta, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(CABECERAS[key])

# ── Constantes matemáticas ────────────────────────────────────────────────────
DIGITS_142857   = [1, 4, 2, 8, 5, 7]
WEIGHTS_142857  = [d / 27 for d in DIGITS_142857]
PHASE_NAMES_142857 = ["INICIO","EXPANSION","CONTRACCION","ACELERACION","EQUILIBRIO","COMPLETUD"]
PHASE_DESC_142857  = [
    "Entrada silenciosa — el mercado busca dirección",
    "Momentum en marcha — fuerza expansiva",
    "Pullback probable — zona de contracción",
    "MÁXIMA ENERGÍA — zona de ruptura",
    "Balance de fuerzas — esperar confirmación",
    "Ciclo completo — posible reversión",
]

DIGITS_PI   = [3, 1, 4, 1, 5, 9]
WEIGHTS_PI  = [d / 23 for d in DIGITS_PI]
TAU         = 2 * math.pi

CUADRANTES = {
    1: ("Q1 [0, π/2]",   "ASCENSO",  "precio subiendo desde la base"),
    2: ("Q2 [π/2, π]",   "CIMA",     "acercándose al techo del ciclo"),
    3: ("Q3 [π, 3π/2]",  "DESCENSO", "cayendo desde la cima"),
    4: ("Q4 [3π/2, 2π]", "BASE",     "tocando fondo — posible rebote"),
}

PI_FRACCIONES = [
    (math.pi/6,   "π/6"),
    (math.pi/4,   "π/4"),
    (math.pi/3,   "π/3"),
    (math.pi/2,   "π/2"),
    (2*math.pi/3, "2π/3"),
    (math.pi,     "π"),
]

GUARDAR_CADA   = 5
DECAY          = 0.95
NEWS_REFRESH_SEC = 180
NEWS_MAX_ITEMS   = 6

NEWS_POS = ["approval","adoption","bullish","surge","rally","breakout","institutional",
            "inflows","accumulation","partnership","launch","record high","soars","beat expectations"]
NEWS_NEG = ["hack","lawsuit","ban","crackdown","sell-off","liquidation","outflows",
            "fraud","exploit","delay","investigation","drop","slump","bearish"]
NEWS_NEU = ["sideways","range","mixed","uncertain","wait and see"]

# ── Estado global ─────────────────────────────────────────────────────────────
def nuevo_estado():
    return {"precio":0.0,"precio_prev":0.0,"cambio_pct":0.0,
            "high24":0.0,"low24":0.0,"vol24":0.0,"trades24":0,
            "bid":0.0,"ask":0.0,"precios":deque(maxlen=120),
            "tick":0,"buy_vol":0.0,"sell_vol":0.0,
            "senal":"ESPERA","fuerza":"-","senal_prev":"ESPERA",
            "connected":False,"errores":0}

btc = nuevo_estado()
eth = nuevo_estado()
btc.update({"osc":0.0,"fase":0})
eth.update({"osc_pi":0.0,"fase_rad":0.0,"sin_fase":0.0,"cos_fase":0.0,
            "vel_angular":0.0,"cuadrante":1,"fases_ant":deque(maxlen=10)})

sesion = {"inicio":datetime.now(),
          "btc_precio_ini":0.0,"eth_precio_ini":0.0,
          "btc_compras":0,"btc_ventas":0,"eth_compras":0,"eth_ventas":0,
          "resonancias":0,"btc_registros":0,"eth_registros":0,
          "ult_cambio_btc":None,"ult_cambio_eth":None,
          "resonancia_previa":"NEUTRO"}

noticias = {"senal":"NEUTRAL_NEWS","score":0.0,"confianza":"-",
            "fuentes":0,"titulos":[],"resumen":"Analizando noticias...",
            "ultima_actualizacion":None,"errores":0}

# ── Noticias ──────────────────────────────────────────────────────────────────
def _norm_txt(txt):
    txt = unescape(txt or "")
    return " ".join(txt.replace("\n"," ").replace("\r"," ").split())

def _score_text(txt):
    t = _norm_txt(txt).lower()
    pos = sum(1 for w in NEWS_POS if w in t)
    neg = sum(1 for w in NEWS_NEG if w in t)
    neu = sum(1 for w in NEWS_NEU if w in t)
    score = (pos - neg) / max(1, pos + neg + neu)
    if score > 0.20:
        return round(max(-1.0,min(1.0,score)),4), "BULLISH_NEWS", "FUERTE" if score>0.45 else "MODERADA"
    elif score < -0.20:
        return round(max(-1.0,min(1.0,score)),4), "BEARISH_NEWS", "FUERTE" if score<-0.45 else "MODERADA"
    return round(max(-1.0,min(1.0,score)),4), "NEUTRAL_NEWS", "DÉBIL"

def _rss_urls():
    queries = ["bitcoin btc","bitcoin price","bitcoin regulation","bitcoin etf"]
    return [f"https://news.google.com/rss/search?q={quote_plus(q)}+when:1d&hl=en-US&gl=US&ceid=US:en"
            for q in queries]

def _fetch_rss_items(url, limit=NEWS_MAX_ITEMS):
    req = Request(url, headers={"User-Agent":"Mozilla/5.0"})
    with urlopen(req, timeout=12) as resp:
        data = resp.read()
    root = ET.fromstring(data)
    return [{"title":_norm_txt(it.findtext("title","")),
             "desc":_norm_txt(it.findtext("description","")),
             "link":_norm_txt(it.findtext("link",""))}
            for it in root.findall(".//item")[:limit]]

def analizar_noticias_btc():
    items = []
    for url in _rss_urls():
        try: items.extend(_fetch_rss_items(url))
        except: continue
    if not items:
        raise RuntimeError("Sin noticias")
    vistos, top = set(), []
    for it in items:
        key = (it["title"], it["link"])
        if key in vistos: continue
        vistos.add(key)
        score, senal, conf = _score_text(f"{it['title']} {it['desc']}")
        top.append((score, senal, conf, it))
    top.sort(key=lambda x: abs(x[0]), reverse=True)
    top = top[:NEWS_MAX_ITEMS]
    if not top: raise RuntimeError("Sin items")
    pesos = [1.0/(i+1) for i in range(len(top))]
    agg = sum(top[i][0]*pesos[i] for i in range(len(top))) / sum(pesos)
    if agg > 0.15:   senal, conf = "BULLISH_NEWS", "FUERTE" if agg>0.35 else "MODERADA"
    elif agg < -0.15: senal, conf = "BEARISH_NEWS", "FUERTE" if agg<-0.35 else "MODERADA"
    else:             senal, conf = "NEUTRAL_NEWS", "DÉBIL"
    return {"senal":senal,"score":round(float(agg),4),"confianza":conf,
            "fuentes":len(top),"titulos":[x[3]["title"] for x in top],
            "resumen":" | ".join(x[3]["title"] for x in top[:3])}

def guardar_noticias():
    ts = datetime.now().isoformat(timespec="seconds")
    with open(ARCHIVOS["noticias"],"a",newline="",encoding="utf-8") as f:
        csv.writer(f).writerow([ts,noticias["senal"],noticias["score"],
                                 noticias["confianza"],noticias["fuentes"],
                                 " || ".join(noticias["titulos"][:NEWS_MAX_ITEMS]),
                                 noticias["resumen"]])

async def news_agent():
    while True:
        try:
            data = await asyncio.to_thread(analizar_noticias_btc)
            noticias.update(data)
            noticias["ultima_actualizacion"] = datetime.now()
            guardar_noticias()
        except Exception:
            noticias["errores"] += 1
        await asyncio.sleep(NEWS_REFRESH_SEC)

# ── Lógica 142857 ─────────────────────────────────────────────────────────────
def calc_osc_142857(e):
    p = list(e["precios"])
    if len(p) < 7: return 0.0
    cambios = [p[i]-p[i-1] for i in range(len(p)-6, len(p))]
    osc = sum(cambios[i]*WEIGHTS_142857[i] for i in range(6))
    rango = max(p)-min(p)
    return 0.0 if rango==0 else max(-1.0,min(1.0,osc/rango))

def senal_142857(osc, fase, bp):
    d  = DIGITS_142857[fase]
    up = fase in (0,1,3)
    dn = fase in (4,5)
    ao = abs(osc)
    if osc>0.15 and up and bp>0.5:
        s = "COMPRA"
        f = f"FUERTE x{d}" if (fase==3 or ao>0.5) else (f"MODERADA x{d}" if ao>0.3 else f"DÉBIL x{d}")
    elif osc<-0.15 and dn and bp<0.5:
        s = "VENTA"
        f = f"FUERTE x{d}" if (fase==5 or ao>0.5) else (f"MODERADA x{d}" if ao>0.3 else f"DÉBIL x{d}")
    elif osc>0.05:  s,f = "SESGO ALCISTA","pendiente"
    elif osc<-0.05: s,f = "SESGO BAJISTA","pendiente"
    else:           s,f = "ESPERA","lateral"
    return s, f

def niveles_142857(precio, h24, l24):
    u = (h24-l24)/7 if h24!=l24 else 0
    return [precio+u*n for n in [1,2,3]], [precio-u*n for n in [1,2,3]]

# ── Lógica 2π ─────────────────────────────────────────────────────────────────
def calc_osc_pi(e):
    p = list(e["precios"])
    if len(p) < 7: return 0.0
    cambios = [p[i]-p[i-1] for i in range(len(p)-6, len(p))]
    osc = sum(cambios[i]*WEIGHTS_PI[i] for i in range(6))
    rango = max(p)-min(p)
    return 0.0 if rango==0 else max(-1.0,min(1.0,osc/rango))

def fase_2pi(precio, h24, l24):
    rango = h24-l24
    if rango==0: return 0.0
    return max(0.0,min(1.0,(precio-l24)/rango))*TAU

def cuadrante(rad):
    if rad < math.pi/2: return 1
    if rad < math.pi:   return 2
    if rad < 3*math.pi/2: return 3
    return 4

def vel_angular(e):
    fs = list(e["fases_ant"])
    if len(fs)<2: return 0.0
    deltas = []
    for i in range(1,len(fs)):
        d = fs[i]-fs[i-1]
        if d>math.pi:  d -= TAU
        if d<-math.pi: d += TAU
        deltas.append(d)
    return sum(deltas)/len(deltas)

def senal_2pi(e):
    osc,q,sv,v = e["osc_pi"],e["cuadrante"],e["sin_fase"],e["vel_angular"]
    ao = abs(osc)
    zc, zv = q in (1,4), q in (2,3)
    if osc>0.12 and zc and sv>0.1:
        s = "COMPRA 2π"
        f = ("FUERTE (Q1 ascenso)" if q==1 and v>0 and ao>0.4 else
             "FUERTE (Q4 rebote)"  if q==4 else f"MODERADA Q{q}")
    elif osc<-0.12 and zv and sv<-0.1:
        s = "VENTA 2π"
        f = ("FUERTE (Q3 caída)"  if q==3 and v<0 and ao>0.4 else
             "FUERTE (Q2 cima)"   if q==2 else f"MODERADA Q{q}")
    elif osc>0.04:  s,f = "SESGO ALCISTA 2π", f"Q{q}-{CUADRANTES[q][1]}"
    elif osc<-0.04: s,f = "SESGO BAJISTA 2π", f"Q{q}-{CUADRANTES[q][1]}"
    else:           s,f = "ESPERA 2π",         f"Q{q}-{CUADRANTES[q][2]}"
    return s, f

def niveles_2pi(precio, h24, l24):
    rango = h24-l24
    if rango==0: return []
    return [(nom, l24+rango*(frac/TAU), l24+rango*(frac/TAU)-precio)
            for frac,nom in PI_FRACCIONES]

# ── Resonancia ────────────────────────────────────────────────────────────────
def evaluar_resonancia():
    sb,se = btc["senal"],eth["senal"]
    ob,oe = btc["osc"],eth["osc_pi"]
    alc_b = "COMPRA" in sb or "ALCISTA" in sb
    baj_b = "VENTA"  in sb or "BAJISTA" in sb
    alc_e = "COMPRA" in se or "ALCISTA" in se
    baj_e = "VENTA"  in se or "BAJISTA" in se
    f_b   = "COMPRA" in sb or "VENTA"   in sb
    f_e   = "COMPRA" in se or "VENTA"   in se
    if alc_b and alc_e:
        t = "RESONANCIA ALCISTA"
        f = f"{'MÁXIMA' if f_b and f_e else 'MODERADA'} (osc142={ob:+.3f} oscπ={oe:+.3f})"
    elif baj_b and baj_e:
        t = "RESONANCIA BAJISTA"
        f = f"{'MÁXIMA' if f_b and f_e else 'MODERADA'} (osc142={ob:+.3f} oscπ={oe:+.3f})"
    elif (alc_b and baj_e) or (baj_b and alc_e):
        t,f = "DIVERGENCIA","BTC y ETH opuestos — cautela"
    else:
        t,f = "NEUTRO","sin alineación"
    return t, f

def evaluar_contexto_final():
    tipo_r, fuerza_r = evaluar_resonancia()
    senal_news = noticias["senal"]
    score_news = noticias["score"]
    sesgo_tecnico = 1 if "ALCISTA" in tipo_r else (-1 if "BAJISTA" in tipo_r else 0)
    sesgo_news    = 1 if senal_news=="BULLISH_NEWS" else (-1 if senal_news=="BEARISH_NEWS" else 0)
    combinada = sesgo_tecnico + sesgo_news * 0.75
    if combinada >= 1.5:
        final,detalle = "CONFLUENCIA ALCISTA", f"Técnico={tipo_r} | Noticias={senal_news} ({score_news:+.2f})"
    elif combinada <= -1.5:
        final,detalle = "CONFLUENCIA BAJISTA", f"Técnico={tipo_r} | Noticias={senal_news} ({score_news:+.2f})"
    elif sesgo_news!=0 and sesgo_tecnico!=0 and sesgo_news!=sesgo_tecnico:
        final,detalle = "CHOQUE TÉC./NOTICIAS", f"Técnico={tipo_r} | Noticias={senal_news} ({score_news:+.2f})"
    elif sesgo_news!=0:
        final,detalle = "SESGO NOTICIAS", f"Noticias={senal_news} ({score_news:+.2f})"
    else:
        final,detalle = "SIN SESGO", f"Técnico={tipo_r} | Noticias={senal_news} ({score_news:+.2f})"
    return final, detalle, tipo_r, fuerza_r

# ── CSV helpers ───────────────────────────────────────────────────────────────
def bpct(e):
    return e["buy_vol"]/(e["buy_vol"]+e["sell_vol"]+1e-9)

def guardar_btc():
    e,ts,bp = btc,datetime.now().isoformat(timespec="seconds"),bpct(btc)
    r,s = niveles_142857(e["precio"],e["high24"],e["low24"])
    with open(ARCHIVOS["btc_mercado"],"a",newline="",encoding="utf-8") as f:
        csv.writer(f).writerow([ts,round(e["precio"],2),round(e["cambio_pct"],4),
            round(e["high24"],2),round(e["low24"],2),round(e["vol24"],4),e["trades24"],
            round(e["bid"],2),round(e["ask"],2),round(e["ask"]-e["bid"],2),round(e["osc"],6),
            DIGITS_142857[e["fase"]],PHASE_NAMES_142857[e["fase"]],e["senal"],e["fuerza"],
            round(bp,4),round(1-bp,4),round(r[0],2),round(r[1],2),round(r[2],2),
            round(s[0],2),round(s[1],2),round(s[2],2),e["tick"]])
    sesion["btc_registros"] += 1

def guardar_eth():
    e,ts,bp = eth,datetime.now().isoformat(timespec="seconds"),bpct(eth)
    niv = niveles_2pi(e["precio"],e["high24"],e["low24"])
    vals = [round(n[1],2) for n in niv]+[0]*(6-len(niv))
    with open(ARCHIVOS["eth_mercado"],"a",newline="",encoding="utf-8") as f:
        csv.writer(f).writerow([ts,round(e["precio"],2),round(e["cambio_pct"],4),
            round(e["high24"],2),round(e["low24"],2),round(e["vol24"],4),
            round(e["bid"],2),round(e["ask"],2),round(e["ask"]-e["bid"],2),round(e["osc_pi"],6),
            round(e["fase_rad"],6),round(math.degrees(e["fase_rad"]),2),e["cuadrante"],
            round(e["sin_fase"],4),round(e["cos_fase"],4),round(e["vel_angular"],6),
            e["senal"],e["fuerza"],round(bp,4),round(1-bp,4),*vals[:6],e["tick"]])
    sesion["eth_registros"] += 1

def guardar_senal(activo, nueva, prev):
    e = btc if activo=="btc" else eth
    ts = datetime.now().isoformat(timespec="seconds")
    bp = bpct(e)
    k = f"ult_cambio_{activo}"
    dur = round((datetime.now()-sesion[k]).total_seconds()) if sesion[k] else 0
    sesion[k] = datetime.now()
    if activo=="btc":
        row = [ts,prev,nueva,e["fuerza"],round(e["precio"],2),round(e["osc"],6),
               DIGITS_142857[e["fase"]],PHASE_NAMES_142857[e["fase"]],round(bp,4),dur]
        ar = ARCHIVOS["btc_senales"]
        if "COMPRA" in nueva: sesion["btc_compras"] += 1
        elif "VENTA" in nueva: sesion["btc_ventas"] += 1
    else:
        row = [ts,prev,nueva,e["fuerza"],round(e["precio"],2),round(e["osc_pi"],6),
               round(math.degrees(e["fase_rad"]),2),e["cuadrante"],round(e["sin_fase"],4),round(bp,4),dur]
        ar = ARCHIVOS["eth_senales"]
        if "COMPRA" in nueva: sesion["eth_compras"] += 1
        elif "VENTA" in nueva: sesion["eth_ventas"] += 1
    with open(ar,"a",newline="",encoding="utf-8") as f:
        csv.writer(f).writerow(row)

def guardar_resonancia(tipo, fuerza):
    ts = datetime.now().isoformat(timespec="seconds")
    nota = f"fase_btc={DIGITS_142857[btc['fase']]} Q_eth={eth['cuadrante']}"
    with open(ARCHIVOS["resonancia"],"a",newline="",encoding="utf-8") as f:
        csv.writer(f).writerow([ts,round(btc["precio"],2),round(eth["precio"],2),
            btc["senal"],eth["senal"],round(btc["osc"],6),round(eth["osc_pi"],6),
            tipo,fuerza,round(bpct(btc),4),round(bpct(eth),4),nota])
    sesion["resonancias"] += 1

def guardar_sesion():
    fin = datetime.now()
    dur = round((fin-sesion["inicio"]).total_seconds()/60, 2)
    vb = round((btc["precio"]-sesion["btc_precio_ini"])/sesion["btc_precio_ini"]*100,4) if sesion["btc_precio_ini"] else 0
    ve = round((eth["precio"]-sesion["eth_precio_ini"])/sesion["eth_precio_ini"]*100,4) if sesion["eth_precio_ini"] else 0
    with open(ARCHIVOS["sesiones"],"a",newline="",encoding="utf-8") as f:
        csv.writer(f).writerow([sesion["inicio"].isoformat(timespec="seconds"),
            fin.isoformat(timespec="seconds"),dur,btc["tick"],eth["tick"],
            round(sesion["btc_precio_ini"],2),round(btc["precio"],2),vb,
            round(sesion["eth_precio_ini"],2),round(eth["precio"],2),ve,
            sesion["btc_compras"],sesion["btc_ventas"],
            sesion["eth_compras"],sesion["eth_ventas"],
            sesion["resonancias"],sesion["btc_registros"],sesion["eth_registros"]])

# ── WebSocket broadcast ───────────────────────────────────────────────────────
ws_clients: Set[WebSocket] = set()

def build_state():
    tipo_r, fuerza_r = evaluar_resonancia()
    final, detalle, _, _ = evaluar_contexto_final()
    bp_b, bp_e = bpct(btc), bpct(eth)
    r_btc, s_btc = niveles_142857(btc["precio"],btc["high24"],btc["low24"])
    niv_eth = niveles_2pi(eth["precio"],eth["high24"],eth["low24"])
    return {
        "ts": datetime.now().isoformat(timespec="seconds"),
        "btc": {
            "precio":btc["precio"],"precio_prev":btc["precio_prev"],
            "cambio_pct":btc["cambio_pct"],"high24":btc["high24"],"low24":btc["low24"],
            "vol24":btc["vol24"],"trades24":btc["trades24"],
            "bid":btc["bid"],"ask":btc["ask"],
            "senal":btc["senal"],"fuerza":btc["fuerza"],
            "osc":btc["osc"],"fase":btc["fase"],
            "fase_digit":DIGITS_142857[btc["fase"]],
            "fase_nombre":PHASE_NAMES_142857[btc["fase"]],
            "fase_desc":PHASE_DESC_142857[btc["fase"]],
            "buy_pct":bp_b,"tick":btc["tick"],"connected":btc["connected"],
            "precios":list(btc["precios"])[-80:],
            "res":[round(x,2) for x in r_btc],
            "sop":[round(x,2) for x in s_btc],
        },
        "eth": {
            "precio":eth["precio"],"precio_prev":eth["precio_prev"],
            "cambio_pct":eth["cambio_pct"],"high24":eth["high24"],"low24":eth["low24"],
            "vol24":eth["vol24"],"bid":eth["bid"],"ask":eth["ask"],
            "senal":eth["senal"],"fuerza":eth["fuerza"],
            "osc_pi":eth["osc_pi"],"fase_rad":eth["fase_rad"],
            "fase_deg":math.degrees(eth["fase_rad"]),
            "cuadrante":eth["cuadrante"],"sin_fase":eth["sin_fase"],
            "cos_fase":eth["cos_fase"],"vel_angular":eth["vel_angular"],
            "buy_pct":bp_e,"tick":eth["tick"],"connected":eth["connected"],
            "precios":list(eth["precios"])[-80:],
            "niveles_pi":[[n,round(v,2),round(d,2)] for n,v,d in niv_eth],
        },
        "noticias": {
            "senal":noticias["senal"],"score":noticias["score"],
            "confianza":noticias["confianza"],
            "titulos":noticias["titulos"][:4],
            "resumen":noticias["resumen"],
        },
        "resonancia": {"tipo":tipo_r,"fuerza":fuerza_r},
        "contexto":   {"final":final,"detalle":detalle},
        "sesion": {
            "inicio":sesion["inicio"].isoformat(),
            "dur_min":round((datetime.now()-sesion["inicio"]).total_seconds()/60,1),
            "resonancias":sesion["resonancias"],
            "btc_compras":sesion["btc_compras"],"btc_ventas":sesion["btc_ventas"],
            "eth_compras":sesion["eth_compras"],"eth_ventas":sesion["eth_ventas"],
            "registros":sesion["btc_registros"]+sesion["eth_registros"],
        }
    }

async def broadcast():
    if not ws_clients:
        return
    try:
        payload = json.dumps(build_state())
        dead = set()
        for client in ws_clients:
            try:
                await client.send_text(payload)
            except Exception:
                dead.add(client)
        ws_clients.difference_update(dead)
    except Exception:
        pass

# ── Ticks ─────────────────────────────────────────────────────────────────────
def tick_btc():
    e = btc
    e["osc"]  = calc_osc_142857(e)
    e["fase"] = e["tick"] % 6
    bp = bpct(e)
    nueva, fuerza = senal_142857(e["osc"],e["fase"],bp)
    if sesion["btc_precio_ini"]==0.0: sesion["btc_precio_ini"]=e["precio"]
    if e["tick"]%GUARDAR_CADA==0: guardar_btc()
    if nueva!=e["senal"]:
        guardar_senal("btc",nueva,e["senal"])
        e["senal_prev"]=e["senal"]
    e["senal"]=nueva; e["fuerza"]=fuerza
    _check_resonancia()
    asyncio.create_task(broadcast())

def tick_eth():
    e = eth
    e["osc_pi"]      = calc_osc_pi(e)
    e["fase_rad"]    = fase_2pi(e["precio"],e["high24"],e["low24"])
    e["fases_ant"].append(e["fase_rad"])
    e["vel_angular"] = vel_angular(e)
    e["sin_fase"]    = math.sin(e["fase_rad"])
    e["cos_fase"]    = math.cos(e["fase_rad"])
    e["cuadrante"]   = cuadrante(e["fase_rad"])
    nueva, fuerza    = senal_2pi(e)
    if sesion["eth_precio_ini"]==0.0: sesion["eth_precio_ini"]=e["precio"]
    if e["tick"]%GUARDAR_CADA==0: guardar_eth()
    if nueva!=e["senal"]:
        guardar_senal("eth",nueva,e["senal"])
        e["senal_prev"]=e["senal"]
    e["senal"]=nueva; e["fuerza"]=fuerza
    _check_resonancia()
    asyncio.create_task(broadcast())

def _check_resonancia():
    tipo, fuerza = evaluar_resonancia()
    if tipo!=sesion["resonancia_previa"] and tipo in ("RESONANCIA ALCISTA","RESONANCIA BAJISTA"):
        guardar_resonancia(tipo,fuerza)
    sesion["resonancia_previa"] = tipo if tipo!="NEUTRO" else "NEUTRO"

# ── WebSockets externos ───────────────────────────────────────────────────────
async def binance_ticker():
    url = "wss://stream.binance.com:9443/ws/btcusdt@ticker"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                btc["connected"] = True
                async for msg in ws:
                    d = json.loads(msg)
                    btc["precio_prev"] = btc["precio"] or float(d["c"])
                    btc["precio"]=float(d["c"]); btc["cambio_pct"]=float(d["P"])
                    btc["high24"]=float(d["h"]); btc["low24"]=float(d["l"])
                    btc["vol24"]=float(d["v"]); btc["trades24"]=int(d["n"])
                    btc["bid"]=float(d["b"]); btc["ask"]=float(d["a"])
                    btc["precios"].append(btc["precio"]); btc["tick"]+=1
                    tick_btc()
        except Exception:
            btc["connected"]=False; btc["errores"]+=1; await asyncio.sleep(3)

async def binance_trades():
    url = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                async for msg in ws:
                    d=json.loads(msg); qty=float(d["q"])
                    if d["m"]: btc["sell_vol"]+=qty
                    else:      btc["buy_vol"] +=qty
                    if btc["buy_vol"]+btc["sell_vol"]>5000:
                        btc["buy_vol"]*=DECAY; btc["sell_vol"]*=DECAY
        except Exception:
            await asyncio.sleep(3)

async def bybit_ticker():
    url = "wss://stream.bybit.com/v5/public/spot"
    sub = json.dumps({"op":"subscribe","args":["tickers.ETHUSDT"]})
    while True:
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                await ws.send(sub)
                async for raw in ws:
                    d=json.loads(raw)
                    if d.get("op")=="ping": await ws.send(json.dumps({"op":"pong"})); continue
                    if "tickers" not in d.get("topic",""): continue
                    data=d.get("data",{})
                    if not data or not data.get("lastPrice"): continue
                    eth["connected"]=True
                    eth["precio_prev"]=eth["precio"] or float(data["lastPrice"])
                    eth["precio"]=float(data["lastPrice"])
                    h=data.get("highPrice24h") or data.get("high24h",0)
                    l=data.get("lowPrice24h")  or data.get("low24h", 0)
                    if h: eth["high24"]=float(h)
                    if l: eth["low24"] =float(l)
                    pct=data.get("price24hPcnt",0)
                    try:
                        p=float(pct); eth["cambio_pct"]=p*100 if abs(p)<1 else p
                    except: pass
                    v=data.get("volume24h",0)
                    if v: eth["vol24"]=float(v)
                    b=data.get("bid1Price",0); a=data.get("ask1Price",0)
                    if b: eth["bid"]=float(b)
                    if a: eth["ask"]=float(a)
                    eth["precios"].append(eth["precio"]); eth["tick"]+=1
                    tick_eth()
        except Exception:
            eth["connected"]=False; eth["errores"]+=1; await asyncio.sleep(3)

async def bybit_trades():
    url = "wss://stream.bybit.com/v5/public/spot"
    sub = json.dumps({"op":"subscribe","args":["publicTrade.ETHUSDT"]})
    while True:
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                await ws.send(sub)
                async for raw in ws:
                    d=json.loads(raw)
                    if d.get("op")=="ping": await ws.send(json.dumps({"op":"pong"})); continue
                    if "publicTrade" not in d.get("topic",""): continue
                    for t in d.get("data",[]):
                        qty=float(t.get("v",0)); side=t.get("S","")
                        if side=="Sell": eth["sell_vol"]+=qty
                        else:           eth["buy_vol"] +=qty
                    if eth["buy_vol"]+eth["sell_vol"]>10000:
                        eth["buy_vol"]*=DECAY; eth["sell_vol"]*=DECAY
        except Exception:
            await asyncio.sleep(3)

# ── HTML ──────────────────────────────────────────────────────────────────────
HTML = r"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NEXUS · Sistema Dual 142857 + 2π</title>
<link href="https://fonts.googleapis.com/css2?family=Orbitron:wght@400;700;900&family=JetBrains+Mono:ital,wght@0,300;0,400;0,600;1,400&display=swap" rel="stylesheet">
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#030508;
  --panel:#060d1a;
  --panel2:#080f1e;
  --border:rgba(0,200,255,.1);
  --border2:rgba(155,93,229,.12);
  --btc:#00d4ff;
  --eth:#a855f7;
  --green:#00ff88;
  --red:#ff3366;
  --amber:#f59e0b;
  --white:#ddeeff;
  --dim:#3a5070;
  --mono:'JetBrains Mono',monospace;
  --display:'Orbitron',sans-serif;
}
html,body{height:100%;background:var(--bg);color:var(--white);font-family:var(--mono);overflow-x:hidden}
body{display:flex;flex-direction:column;min-height:100vh}

/* ── BACKGROUND ── */
body::before{
  content:'';position:fixed;inset:0;
  background:radial-gradient(ellipse 80% 60% at 20% 10%,rgba(0,180,255,.04) 0%,transparent 60%),
             radial-gradient(ellipse 60% 50% at 80% 80%,rgba(168,85,247,.04) 0%,transparent 60%);
  pointer-events:none;z-index:0;
}

/* ── HEADER ── */
.hdr{
  position:sticky;top:0;z-index:100;
  display:flex;align-items:center;gap:1rem;
  padding:.6rem 1.2rem;
  background:rgba(3,5,8,.92);
  border-bottom:1px solid var(--border);
  backdrop-filter:blur(12px);
}
.brand{font-family:var(--display);font-size:.85rem;font-weight:900;
  letter-spacing:.15em;color:var(--btc);
  text-shadow:0 0 20px rgba(0,212,255,.5)}
.brand span{color:var(--eth)}
.hdr-mid{flex:1;display:flex;gap:1.5rem;justify-content:center;font-size:.65rem;color:var(--dim)}
.hdr-mid b{color:var(--white);font-weight:600}
.clock{font-family:var(--display);font-size:.75rem;color:var(--amber);letter-spacing:.1em}
.conn-dot{font-size:.7rem;margin-left:.3rem}
.conn-ok{color:var(--green)}
.conn-bad{color:var(--red);animation:blink 1s infinite}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.2}}

/* ── NEWS TICKER ── */
.news-bar{
  display:flex;align-items:center;gap:.8rem;
  padding:.35rem 1.2rem;
  background:rgba(6,13,26,.8);
  border-bottom:1px solid rgba(245,158,11,.15);
  font-size:.6rem;overflow:hidden;
}
.news-label{font-family:var(--display);font-size:.55rem;letter-spacing:.1em;
  color:var(--amber);white-space:nowrap;padding:.15rem .4rem;
  border:1px solid rgba(245,158,11,.3);border-radius:2px}
.news-ticker-wrap{flex:1;overflow:hidden;position:relative}
.news-ticker{
  white-space:nowrap;
  animation:scroll-left 60s linear infinite;
  color:rgba(221,238,255,.7);
}
@keyframes scroll-left{0%{transform:translateX(100%)}100%{transform:translateX(-100%)}}
.news-signal{
  white-space:nowrap;font-size:.58rem;font-weight:600;padding:.15rem .5rem;
  border-radius:2px;border:1px solid;
}
.news-bull{color:var(--green);border-color:rgba(0,255,136,.3);background:rgba(0,255,136,.05)}
.news-bear{color:var(--red);border-color:rgba(255,51,102,.3);background:rgba(255,51,102,.05)}
.news-neut{color:var(--amber);border-color:rgba(245,158,11,.3);background:rgba(245,158,11,.05)}

/* ── MAIN GRID ── */
main{
  flex:1;display:grid;grid-template-columns:1fr 1fr;gap:1px;
  background:var(--border);z-index:1;
}

/* ── ASSET PANEL ── */
.asset-panel{
  background:var(--panel);
  padding:1rem 1.1rem;
  display:flex;flex-direction:column;gap:.7rem;
  position:relative;overflow:hidden;
}
.asset-panel::before{
  content:'';position:absolute;top:0;left:0;right:0;height:2px;
}
.btc-panel::before{background:linear-gradient(90deg,transparent,var(--btc),transparent)}
.eth-panel::before{background:linear-gradient(90deg,transparent,var(--eth),transparent)}

/* asset header */
.asset-hdr{display:flex;align-items:center;gap:.6rem}
.asset-name{font-family:var(--display);font-size:.75rem;font-weight:700;letter-spacing:.1em}
.btc-panel .asset-name{color:var(--btc);text-shadow:0 0 15px rgba(0,212,255,.4)}
.eth-panel .asset-name{color:var(--eth);text-shadow:0 0 15px rgba(168,85,247,.4)}
.asset-exchange{font-size:.55rem;color:var(--dim);letter-spacing:.05em}
.asset-hdr .conn-dot{margin-left:auto}

/* price display */
.price-row{display:flex;align-items:baseline;gap:.8rem}
.price{font-family:var(--display);font-size:1.5rem;font-weight:900;letter-spacing:-.02em}
.price-up{color:var(--green)}
.price-dn{color:var(--red)}
.price-flat{color:var(--white)}
.change{font-size:.75rem;font-weight:600;padding:.1rem .35rem;border-radius:3px}
.chg-up{color:var(--green);background:rgba(0,255,136,.08)}
.chg-dn{color:var(--red);background:rgba(255,51,102,.08)}
.hl-row{display:flex;gap:1rem;font-size:.6rem;color:var(--dim)}
.hl-row span b{color:var(--white)}

/* sparkline */
.sparkline{width:100%;height:70px;border-radius:4px;
  background:rgba(255,255,255,.02);border:1px solid rgba(255,255,255,.05)}

/* section titles */
.sec-title{font-family:var(--display);font-size:.5rem;letter-spacing:.15em;
  color:var(--dim);margin-bottom:.3rem}

/* ── 142857 PHASE WHEEL ── */
.wheel-wrap{display:flex;gap:.8rem;align-items:flex-start}
.phase-wheel{width:110px;height:110px;flex-shrink:0}
.phase-info{flex:1;display:flex;flex-direction:column;gap:.3rem;justify-content:center}
.phase-label{font-size:.55rem;color:var(--dim)}
.phase-val{font-size:.72rem;font-weight:600;color:var(--white);letter-spacing:.05em}
.phase-desc{font-size:.55rem;color:rgba(221,238,255,.55);line-height:1.4;font-style:italic}

/* ── PI ARC ── */
.arc-wrap{display:flex;gap:.8rem;align-items:flex-start}
.pi-arc{width:110px;height:110px;flex-shrink:0}
.arc-info{flex:1;display:flex;flex-direction:column;gap:.3rem;justify-content:center}

/* ── OSCILLATOR BAR ── */
.osc-row{display:flex;align-items:center;gap:.5rem;font-size:.6rem}
.osc-val{color:var(--dim);width:4.5rem;text-align:right;flex-shrink:0}
.osc-bar-wrap{flex:1;height:10px;background:rgba(255,255,255,.05);border-radius:2px;position:relative}
.osc-bar-mid{position:absolute;left:50%;top:0;width:1px;height:100%;background:var(--dim);opacity:.4}
.osc-fill{position:absolute;top:0;height:100%;border-radius:2px;transition:width .3s,left .3s}
.osc-label{color:var(--dim);font-size:.55rem;flex-shrink:0;width:3rem}

/* ── SIGNAL BOX ── */
.signal-box{
  padding:.5rem .8rem;border-radius:4px;border:1px solid;
  display:flex;flex-direction:column;gap:.15rem;
  transition:all .3s;
}
.sig-compra{border-color:rgba(0,255,136,.4);background:rgba(0,255,136,.06);
  box-shadow:0 0 20px rgba(0,255,136,.12)}
.sig-venta{border-color:rgba(255,51,102,.4);background:rgba(255,51,102,.06);
  box-shadow:0 0 20px rgba(255,51,102,.12)}
.sig-alcista{border-color:rgba(0,255,136,.2);background:rgba(0,255,136,.03)}
.sig-bajista{border-color:rgba(255,51,102,.2);background:rgba(255,51,102,.03)}
.sig-espera{border-color:rgba(245,158,11,.2);background:rgba(245,158,11,.03)}
.sig-text{font-family:var(--display);font-size:.7rem;font-weight:700;letter-spacing:.05em}
.sig-fuerza{font-size:.58rem;color:var(--dim)}

/* ── BUY/SELL BAR ── */
.buysell-wrap{display:flex;flex-direction:column;gap:.3rem}
.buysell-bar{height:8px;border-radius:2px;overflow:hidden;display:flex}
.buy-fill{background:var(--green);transition:width .5s}
.sell-fill{background:var(--red);flex:1}
.buysell-pct{display:flex;justify-content:space-between;font-size:.58rem}
.buy-lbl{color:var(--green)}.sell-lbl{color:var(--red)}
.buysell-stats{font-size:.55rem;color:var(--dim)}

/* ── LEVELS ── */
.levels{font-size:.58rem;display:flex;flex-wrap:wrap;gap:.3rem}
.lvl-res{color:var(--green)}.lvl-sop{color:var(--red)}.lvl-pi{color:var(--eth)}

/* ── RESONANCE BAR ── */
.resonance{
  z-index:1;display:grid;grid-template-columns:1fr 1fr;
  gap:1px;background:var(--border);
  border-top:1px solid var(--border);
}
.res-left,.res-right{
  padding:.8rem 1.2rem;background:var(--panel2);
  display:flex;flex-direction:column;gap:.25rem;
}
.res-tipo{
  font-family:var(--display);font-size:.75rem;font-weight:900;letter-spacing:.1em;
  transition:color .5s,text-shadow .5s;
}
.res-alc{color:var(--green);text-shadow:0 0 30px rgba(0,255,136,.4)}
.res-baj{color:var(--red);text-shadow:0 0 30px rgba(255,51,102,.4)}
.res-div{color:var(--amber);text-shadow:0 0 20px rgba(245,158,11,.3)}
.res-neu{color:var(--dim)}
.res-fuerza{font-size:.6rem;color:rgba(221,238,255,.5)}

.ctx-final{font-family:var(--display);font-size:.65rem;font-weight:700;letter-spacing:.06em}
.ctx-alc{color:var(--green)}.ctx-baj{color:var(--red)}.ctx-other{color:var(--amber)}
.ctx-det{font-size:.58rem;color:var(--dim);margin-top:.1rem}

/* ── PULSE ANIMATION ── */
@keyframes pulse-green{
  0%,100%{box-shadow:0 0 12px rgba(0,255,136,.15)}
  50%{box-shadow:0 0 30px rgba(0,255,136,.4)}
}
@keyframes pulse-red{
  0%,100%{box-shadow:0 0 12px rgba(255,51,102,.15)}
  50%{box-shadow:0 0 30px rgba(255,51,102,.4)}
}
.pulse-green{animation:pulse-green 2s ease-in-out infinite}
.pulse-red{animation:pulse-red 2s ease-in-out infinite}

/* ── VOL BADGE ── */
.vol-badge{font-size:.55rem;color:var(--dim);
  background:rgba(255,255,255,.04);padding:.1rem .3rem;border-radius:2px}

/* ── RESPONSIVE ── */
@media(max-width:700px){
  main{grid-template-columns:1fr}
  .wheel-wrap,.arc-wrap{flex-direction:column;align-items:center}
  .price{font-size:1.1rem}
  .resonance{grid-template-columns:1fr}
}
</style>
</head>
<body>

<!-- ── HEADER ── -->
<header class="hdr">
  <div class="brand">NEXUS <span>·</span> 142857 + 2π</div>
  <div class="hdr-mid">
    <span>BTC/Binance <span id="btc-conn" class="conn-dot">●</span></span>
    <span>ETH/Bybit <span id="eth-conn" class="conn-dot">●</span></span>
    <span>Sesión: <b id="ses-dur">0 min</b></span>
    <span>Registros: <b id="ses-reg">0</b></span>
    <span>Resonancias: <b id="ses-res">0</b></span>
  </div>
  <div class="clock" id="clock">--:--:--</div>
</header>

<!-- ── NEWS BAR ── -->
<div class="news-bar">
  <div class="news-label">📡 NEWS</div>
  <div class="news-ticker-wrap">
    <div class="news-ticker" id="news-ticker">Analizando noticias BTC…</div>
  </div>
  <div class="news-signal news-neut" id="news-signal">NEUTRAL</div>
</div>

<!-- ── MAIN GRID ── -->
<main>

<!-- ══ BTC PANEL ══ -->
<section class="asset-panel btc-panel">
  <div class="asset-hdr">
    <div class="asset-name">BTC/USDT</div>
    <div class="asset-exchange">Binance · WebSocket</div>
    <span id="btc-dot" class="conn-dot conn-bad">●</span>
  </div>

  <div class="price-row">
    <div class="price price-flat" id="btc-price">$—</div>
    <div class="change chg-up" id="btc-change">—</div>
  </div>
  <div class="hl-row">
    <span>H <b id="btc-h">—</b></span>
    <span>L <b id="btc-l">—</b></span>
    <span>Sprd <b id="btc-sprd">—</b></span>
    <span class="vol-badge" id="btc-vol">Vol —</span>
    <span class="vol-badge" id="btc-tick">Tick 0</span>
  </div>

  <canvas class="sparkline" id="btc-chart"></canvas>

  <div>
    <div class="sec-title">SISTEMA 142857 · FASE CICLO</div>
    <div class="wheel-wrap">
      <svg class="phase-wheel" id="btc-wheel" viewBox="0 0 200 200"></svg>
      <div class="phase-info">
        <div class="phase-label">Dígito activo</div>
        <div class="phase-val" id="btc-digit">—</div>
        <div class="phase-label" style="margin-top:.2rem">Fase</div>
        <div class="phase-val" id="btc-fname">—</div>
        <div class="phase-desc" id="btc-fdesc">—</div>
        <div class="phase-label" style="margin-top:.3rem">Oscilador 142857</div>
        <div class="phase-val" id="btc-osc">0.00000</div>
      </div>
    </div>
    <div class="osc-row" style="margin-top:.4rem">
      <div class="osc-label">−1</div>
      <div class="osc-bar-wrap">
        <div class="osc-bar-mid"></div>
        <div class="osc-fill" id="btc-oscbar"></div>
      </div>
      <div class="osc-label" style="text-align:left">+1</div>
    </div>
  </div>

  <div class="signal-box sig-espera" id="btc-sigbox">
    <div class="sig-text" id="btc-sig">ESPERA</div>
    <div class="sig-fuerza" id="btc-fuerza">—</div>
  </div>

  <div class="buysell-wrap">
    <div class="buysell-bar">
      <div class="buy-fill" id="btc-buyfill" style="width:50%"></div>
      <div class="sell-fill"></div>
    </div>
    <div class="buysell-pct">
      <span class="buy-lbl" id="btc-buypct">—% Compra</span>
      <span class="sell-lbl" id="btc-sellpct">—% Venta</span>
    </div>
    <div class="buysell-stats">C:<b id="btc-nc">0</b> · V:<b id="btc-nv">0</b></div>
  </div>

  <div>
    <div class="sec-title">RESISTENCIAS / SOPORTES 142857</div>
    <div class="levels" id="btc-levels">—</div>
  </div>
</section>

<!-- ══ ETH PANEL ══ -->
<section class="asset-panel eth-panel">
  <div class="asset-hdr">
    <div class="asset-name">ETH/USDT</div>
    <div class="asset-exchange">Bybit · WebSocket</div>
    <span id="eth-dot" class="conn-dot conn-bad">●</span>
  </div>

  <div class="price-row">
    <div class="price price-flat" id="eth-price">$—</div>
    <div class="change chg-up" id="eth-change">—</div>
  </div>
  <div class="hl-row">
    <span>H <b id="eth-h">—</b></span>
    <span>L <b id="eth-l">—</b></span>
    <span>Sprd <b id="eth-sprd">—</b></span>
    <span class="vol-badge" id="eth-vol">Vol —</span>
    <span class="vol-badge" id="eth-tick">Tick 0</span>
  </div>

  <canvas class="sparkline" id="eth-chart"></canvas>

  <div>
    <div class="sec-title">SISTEMA 2π · ÁNGULO DE FASE</div>
    <div class="arc-wrap">
      <svg class="pi-arc" id="eth-arc" viewBox="0 0 200 200"></svg>
      <div class="arc-info">
        <div class="phase-label">Ángulo θ</div>
        <div class="phase-val" id="eth-deg">0.00°</div>
        <div class="phase-label" style="margin-top:.2rem">Cuadrante</div>
        <div class="phase-val" id="eth-quad">Q1 — ASCENSO</div>
        <div class="phase-desc" id="eth-qdesc">—</div>
        <div class="phase-label" style="margin-top:.3rem">sin θ / cos θ / vel ω</div>
        <div class="phase-val" id="eth-sincos">— / — / —</div>
        <div class="phase-label" style="margin-top:.2rem">Oscilador 2π</div>
        <div class="phase-val" id="eth-osc">0.00000</div>
      </div>
    </div>
    <div class="osc-row" style="margin-top:.4rem">
      <div class="osc-label">−1</div>
      <div class="osc-bar-wrap">
        <div class="osc-bar-mid"></div>
        <div class="osc-fill" id="eth-oscbar"></div>
      </div>
      <div class="osc-label" style="text-align:left">+1</div>
    </div>
  </div>

  <div class="signal-box sig-espera" id="eth-sigbox">
    <div class="sig-text" id="eth-sig">ESPERA</div>
    <div class="sig-fuerza" id="eth-fuerza">—</div>
  </div>

  <div class="buysell-wrap">
    <div class="buysell-bar">
      <div class="buy-fill" id="eth-buyfill" style="width:50%"></div>
      <div class="sell-fill"></div>
    </div>
    <div class="buysell-pct">
      <span class="buy-lbl" id="eth-buypct">—% Compra</span>
      <span class="sell-lbl" id="eth-sellpct">—% Venta</span>
    </div>
    <div class="buysell-stats">C:<b id="eth-nc">0</b> · V:<b id="eth-nv">0</b></div>
  </div>

  <div>
    <div class="sec-title">NIVELES π</div>
    <div class="levels" id="eth-levels">—</div>
  </div>
</section>
</main>

<!-- ── RESONANCE BAR ── -->
<div class="resonance">
  <div class="res-left">
    <div class="sec-title">⚡ RESONANCIA DUAL</div>
    <div class="res-tipo res-neu" id="res-tipo">NEUTRO</div>
    <div class="res-fuerza" id="res-fuerza">sin alineación</div>
  </div>
  <div class="res-right">
    <div class="sec-title">🧭 CONTEXTO FINAL (técnico + noticias)</div>
    <div class="ctx-final ctx-other" id="ctx-final">—</div>
    <div class="ctx-det" id="ctx-det">—</div>
  </div>
</div>

<script>
// ── PHASE WHEEL (142857) ──────────────────────────────────────────────────────
const DIGITS = [1,4,2,8,5,7];
const PNAMES = ['INICIO','EXPAN','CONTR','ACELER','EQUIL','COMPLET'];
const COLORS_WHEEL = ['#1a4060','#1a4060','#1a4060','#1a4060','#1a4060','#1a4060'];

function initWheel(svgId) {
  const svg = document.getElementById(svgId);
  svg.innerHTML = '';
  const cx=100,cy=100,r=88,ri=40;
  for(let i=0;i<6;i++){
    const a0=(i*60-90)*Math.PI/180;
    const a1=((i+1)*60-90)*Math.PI/180;
    const x1=cx+r*Math.cos(a0),y1=cy+r*Math.sin(a0);
    const x2=cx+r*Math.cos(a1),y2=cy+r*Math.sin(a1);
    const x3=cx+ri*Math.cos(a1),y3=cy+ri*Math.sin(a1);
    const x4=cx+ri*Math.cos(a0),y4=cy+ri*Math.sin(a0);
    const path=document.createElementNS('http://www.w3.org/2000/svg','path');
    path.setAttribute('d',`M${x1},${y1} A${r},${r},0,0,1,${x2},${y2} L${x3},${y3} A${ri},${ri},0,0,0,${x4},${y4} Z`);
    path.setAttribute('fill',COLORS_WHEEL[i]);
    path.setAttribute('stroke','#030508');
    path.setAttribute('stroke-width','2');
    path.setAttribute('id',`${svgId}-s${i}`);
    svg.appendChild(path);
    // digit label
    const am=(a0+a1)/2, lr=66;
    const tx=cx+lr*Math.cos(am), ty=cy+lr*Math.sin(am);
    const t=document.createElementNS('http://www.w3.org/2000/svg','text');
    t.setAttribute('x',tx);t.setAttribute('y',ty);
    t.setAttribute('text-anchor','middle');t.setAttribute('dominant-baseline','middle');
    t.setAttribute('fill','#3a5070');t.setAttribute('font-size','14');
    t.setAttribute('font-family','Orbitron,sans-serif');t.setAttribute('font-weight','700');
    t.textContent=DIGITS[i];
    t.setAttribute('id',`${svgId}-d${i}`);
    svg.appendChild(t);
    // name label (small)
    const lr2=72;
    const tx2=cx+(lr2+14)*Math.cos(am), ty2=cy+(lr2+14)*Math.sin(am);
    const tn=document.createElementNS('http://www.w3.org/2000/svg','text');
    tn.setAttribute('x',tx2);tn.setAttribute('y',ty2+12);
    tn.setAttribute('text-anchor','middle');tn.setAttribute('dominant-baseline','middle');
    tn.setAttribute('fill','#2a3a50');tn.setAttribute('font-size','6');
    tn.setAttribute('font-family','JetBrains Mono,monospace');
    tn.textContent=PNAMES[i];
    svg.appendChild(tn);
  }
  // center circle
  const circ=document.createElementNS('http://www.w3.org/2000/svg','circle');
  circ.setAttribute('cx',cx);circ.setAttribute('cy',cy);circ.setAttribute('r',ri-4);
  circ.setAttribute('fill','#030508');circ.setAttribute('stroke','#1a2d4a');circ.setAttribute('stroke-width','1');
  svg.appendChild(circ);
}

function updateWheel(svgId, fase, isbtc) {
  const accent=isbtc?'#00d4ff':'#a855f7';
  for(let i=0;i<6;i++){
    const s=document.getElementById(`${svgId}-s${i}`);
    const d=document.getElementById(`${svgId}-d${i}`);
    if(!s||!d)continue;
    if(i===fase){
      s.setAttribute('fill', isbtc?'rgba(0,180,255,.18)':'rgba(168,85,247,.18)');
      s.setAttribute('stroke',accent);s.setAttribute('stroke-width','2');
      d.setAttribute('fill',accent);
    } else {
      s.setAttribute('fill',COLORS_WHEEL[i]);
      s.setAttribute('stroke','#030508');s.setAttribute('stroke-width','2');
      d.setAttribute('fill','#3a5070');
    }
  }
}

// ── PI ARC ───────────────────────────────────────────────────────────────────
const Q_COLORS=['#00c070','#a855f7','#ff3366','#00c070'];
const Q_LABELS=['ASCENSO','CIMA','DESCENSO','BASE'];

function initArc(svgId) {
  const svg=document.getElementById(svgId);
  svg.innerHTML='';
  const cx=100,cy=100,r=88,ri=40;
  // 4 quadrants
  for(let i=0;i<4;i++){
    const a0=(i*90-90)*Math.PI/180;
    const a1=((i+1)*90-90)*Math.PI/180;
    const x1=cx+r*Math.cos(a0),y1=cy+r*Math.sin(a0);
    const x2=cx+r*Math.cos(a1),y2=cy+r*Math.sin(a1);
    const x3=cx+ri*Math.cos(a1),y3=cy+ri*Math.sin(a1);
    const x4=cx+ri*Math.cos(a0),y4=cy+ri*Math.sin(a0);
    const path=document.createElementNS('http://www.w3.org/2000/svg','path');
    path.setAttribute('d',`M${x1},${y1} A${r},${r},0,0,1,${x2},${y2} L${x3},${y3} A${ri},${ri},0,0,0,${x4},${y4} Z`);
    path.setAttribute('fill','#0a0f1a');path.setAttribute('stroke','#030508');path.setAttribute('stroke-width','2');
    path.setAttribute('id',`${svgId}-q${i}`);
    svg.appendChild(path);
    const am=(a0+a1)/2,lr=68;
    const t=document.createElementNS('http://www.w3.org/2000/svg','text');
    t.setAttribute('x',cx+lr*Math.cos(am));t.setAttribute('y',cy+lr*Math.sin(am));
    t.setAttribute('text-anchor','middle');t.setAttribute('dominant-baseline','middle');
    t.setAttribute('fill','#1a2d4a');t.setAttribute('font-size','7');
    t.setAttribute('font-family','JetBrains Mono,monospace');
    t.textContent=`Q${i+1}`;svg.appendChild(t);
  }
  // tick marks for π fractions
  const fracs=[Math.PI/6,Math.PI/4,Math.PI/3,Math.PI/2,2*Math.PI/3,Math.PI];
  for(const frac of fracs){
    const a=frac-Math.PI/2;
    const line=document.createElementNS('http://www.w3.org/2000/svg','line');
    line.setAttribute('x1',cx+(r-6)*Math.cos(a));line.setAttribute('y1',cy+(r-6)*Math.sin(a));
    line.setAttribute('x2',cx+r*Math.cos(a));line.setAttribute('y2',cy+r*Math.sin(a));
    line.setAttribute('stroke','#2a3a50');line.setAttribute('stroke-width','1');
    svg.appendChild(line);
  }
  // center
  const circ=document.createElementNS('http://www.w3.org/2000/svg','circle');
  circ.setAttribute('cx',cx);circ.setAttribute('cy',cy);circ.setAttribute('r',ri-4);
  circ.setAttribute('fill','#030508');circ.setAttribute('stroke','#1a2d4a');circ.setAttribute('stroke-width','1');
  svg.appendChild(circ);
  // indicator dot
  const dot=document.createElementNS('http://www.w3.org/2000/svg','circle');
  dot.setAttribute('cx',cx);dot.setAttribute('cy',cy-88+10);dot.setAttribute('r','5');
  dot.setAttribute('fill','#a855f7');dot.setAttribute('id',`${svgId}-dot`);
  dot.setAttribute('filter','url(#glow)');
  svg.appendChild(dot);
  // glow filter
  const defs=document.createElementNS('http://www.w3.org/2000/svg','defs');
  defs.innerHTML=`<filter id="glow"><feGaussianBlur stdDeviation="3" result="coloredBlur"/><feMerge><feMergeNode in="coloredBlur"/><feMergeNode in="SourceGraphic"/></feMerge></filter>`;
  svg.insertBefore(defs,svg.firstChild);
}

function updateArc(svgId, rad_val, q) {
  const cx=100,cy=100,r=64;
  const angle=rad_val-Math.PI/2;
  const dot=document.getElementById(`${svgId}-dot`);
  if(dot){
    dot.setAttribute('cx',cx+r*Math.cos(angle));
    dot.setAttribute('cy',cy+r*Math.sin(angle));
  }
  for(let i=0;i<4;i++){
    const el=document.getElementById(`${svgId}-q${i}`);
    if(!el)continue;
    if(i===q-1){
      el.setAttribute('fill','rgba(168,85,247,.12)');
      el.setAttribute('stroke','rgba(168,85,247,.4)');el.setAttribute('stroke-width','1.5');
    } else {
      el.setAttribute('fill','#0a0f1a');
      el.setAttribute('stroke','#030508');el.setAttribute('stroke-width','2');
    }
  }
}

// ── SPARKLINE ─────────────────────────────────────────────────────────────────
function drawSparkline(canvasId, prices, color) {
  const canvas=document.getElementById(canvasId);
  if(!canvas)return;
  const ctx=canvas.getContext('2d');
  const W=canvas.offsetWidth||canvas.width;
  const H=canvas.offsetHeight||canvas.height;
  canvas.width=W;canvas.height=H;
  ctx.clearRect(0,0,W,H);
  if(!prices||prices.length<2)return;
  const mn=Math.min(...prices),mx=Math.max(...prices);
  const rng=mx-mn||1;
  const pts=prices.map((p,i)=>({
    x:i*(W/(prices.length-1)),
    y:H-(((p-mn)/rng)*(H-10)+5)
  }));
  // gradient fill
  const grad=ctx.createLinearGradient(0,0,0,H);
  grad.addColorStop(0,color.replace(')',',0.25)').replace('rgb','rgba'));
  grad.addColorStop(1,'rgba(0,0,0,0)');
  ctx.beginPath();
  ctx.moveTo(pts[0].x,pts[0].y);
  pts.forEach(p=>ctx.lineTo(p.x,p.y));
  ctx.lineTo(W,H);ctx.lineTo(0,H);ctx.closePath();
  ctx.fillStyle=grad;ctx.fill();
  // line
  ctx.beginPath();
  ctx.moveTo(pts[0].x,pts[0].y);
  pts.forEach(p=>ctx.lineTo(p.x,p.y));
  ctx.strokeStyle=color;ctx.lineWidth=1.5;ctx.stroke();
  // last dot
  const lp=pts[pts.length-1];
  ctx.beginPath();ctx.arc(lp.x,lp.y,3,0,Math.PI*2);
  ctx.fillStyle=color;ctx.fill();
}

// ── SIGNAL CLASS ──────────────────────────────────────────────────────────────
function sigClass(s) {
  if(s.includes('COMPRA'))return'sig-compra pulse-green';
  if(s.includes('VENTA'))return'sig-venta pulse-red';
  if(s.includes('ALCISTA'))return'sig-alcista';
  if(s.includes('BAJISTA'))return'sig-bajista';
  return'sig-espera';
}

// ── OSC BAR ───────────────────────────────────────────────────────────────────
function updateOscBar(id, val) {
  const el=document.getElementById(id);
  if(!el)return;
  const clamped=Math.max(-1,Math.min(1,val));
  if(clamped>=0){
    el.style.left='50%';
    el.style.width=(clamped*50)+'%';
    el.style.background='var(--green)';
  } else {
    el.style.left=(50+clamped*50)+'%';
    el.style.width=(-clamped*50)+'%';
    el.style.background='var(--red)';
  }
}

// ── MAIN UPDATE ───────────────────────────────────────────────────────────────
function fmt(n,dec=2){return n==null||n===0?'—':n.toLocaleString('en-US',{minimumFractionDigits:dec,maximumFractionDigits:dec})}
function fmtPct(n){const s=(n>=0?'+':'')+n.toFixed(2)+'%';return s}
function setText(id,v){const el=document.getElementById(id);if(el)el.textContent=v}
function setClass(id,cls){const el=document.getElementById(id);if(el)el.className=cls}

function update(d) {
  const b=d.btc,e=d.eth,n=d.noticias,r=d.resonancia,ctx=d.contexto,ses=d.sesion;

  // ── clock
  setText('clock',d.ts?d.ts.slice(11,19):'');

  // ── session
  setText('ses-dur',ses.dur_min+' min');
  setText('ses-reg',ses.registros);
  setText('ses-res',ses.resonancias);

  // ── BTC ──
  const bUp=b.precio>=b.precio_prev;
  document.getElementById('btc-price').className='price '+(bUp?'price-up':'price-dn');
  setText('btc-price','$'+fmt(b.precio,2));
  const bChg=fmtPct(b.cambio_pct);
  setText('btc-change',bChg);
  setClass('btc-change','change '+(b.cambio_pct>=0?'chg-up':'chg-dn'));
  setText('btc-h','$'+fmt(b.high24,0));
  setText('btc-l','$'+fmt(b.low24,0));
  setText('btc-sprd','$'+fmt(b.ask-b.bid,1));
  setText('btc-vol','Vol '+fmt(b.vol24,0));
  setText('btc-tick','Tick '+b.tick);
  const btcConn=b.connected;
  setClass('btc-dot','conn-dot '+(btcConn?'conn-ok':'conn-bad'));
  setClass('btc-conn','conn-dot '+(btcConn?'conn-ok':'conn-bad'));
  drawSparkline('btc-chart',b.precios,'#00d4ff');

  // 142857
  setText('btc-digit',b.fase_digit+' (×'+b.fase_digit+')');
  setText('btc-fname',b.fase_nombre);
  setText('btc-fdesc',b.fase_desc);
  setText('btc-osc',(b.osc>=0?'+':'')+b.osc.toFixed(5));
  updateWheel('btc-wheel',b.fase,true);
  updateOscBar('btc-oscbar',b.osc);

  // btc signal
  const bsc=sigClass(b.senal);
  document.getElementById('btc-sigbox').className='signal-box '+bsc;
  setText('btc-sig',b.senal);
  setText('btc-fuerza',b.fuerza);

  // btc buy/sell
  const bpct=b.buy_pct*100;
  document.getElementById('btc-buyfill').style.width=bpct+'%';
  setText('btc-buypct',bpct.toFixed(1)+'% Compra');
  setText('btc-sellpct',(100-bpct).toFixed(1)+'% Venta');
  setText('btc-nc',ses.btc_compras);
  setText('btc-nv',ses.btc_ventas);

  // btc levels
  if(b.res&&b.sop){
    let html='';
    b.res.forEach(v=>html+=`<span class="lvl-res">R $${fmt(v,0)}</span>`);
    b.sop.forEach(v=>html+=`<span class="lvl-sop">S $${fmt(v,0)}</span>`);
    document.getElementById('btc-levels').innerHTML=html;
  }

  // ── ETH ──
  const eUp=e.precio>=e.precio_prev;
  document.getElementById('eth-price').className='price '+(eUp?'price-up':'price-dn');
  setText('eth-price','$'+fmt(e.precio,2));
  setText('eth-change',fmtPct(e.cambio_pct));
  setClass('eth-change','change '+(e.cambio_pct>=0?'chg-up':'chg-dn'));
  setText('eth-h','$'+fmt(e.high24,0));
  setText('eth-l','$'+fmt(e.low24,0));
  setText('eth-sprd','$'+fmt(e.ask-e.bid,3));
  setText('eth-vol','Vol '+fmt(e.vol24,0));
  setText('eth-tick','Tick '+e.tick);
  const ethConn=e.connected;
  setClass('eth-dot','conn-dot '+(ethConn?'conn-ok':'conn-bad'));
  setClass('eth-conn','conn-dot '+(ethConn?'conn-ok':'conn-bad'));
  drawSparkline('eth-chart',e.precios,'#a855f7');

  // 2π
  setText('eth-deg',e.fase_deg.toFixed(2)+'°  ('+e.fase_rad.toFixed(4)+' rad)');
  const qdata=['','ASCENSO','CIMA','DESCENSO','BASE'];
  const qdesc_=['','precio subiendo desde la base','acercándose al techo del ciclo','cayendo desde la cima','tocando fondo — posible rebote'];
  setText('eth-quad','Q'+e.cuadrante+' — '+qdata[e.cuadrante]);
  setText('eth-qdesc',qdesc_[e.cuadrante]);
  setText('eth-sincos','sin '+e.sin_fase.toFixed(4)+' / cos '+e.cos_fase.toFixed(4)+' / ω '+(e.vel_angular>=0?'+':'')+e.vel_angular.toFixed(5));
  setText('eth-osc',(e.osc_pi>=0?'+':'')+e.osc_pi.toFixed(5));
  updateArc('eth-arc',e.fase_rad,e.cuadrante);
  updateOscBar('eth-oscbar',e.osc_pi);

  // eth signal
  const esc=sigClass(e.senal);
  document.getElementById('eth-sigbox').className='signal-box '+esc;
  setText('eth-sig',e.senal);
  setText('eth-fuerza',e.fuerza);

  // eth buy/sell
  const epct=e.buy_pct*100;
  document.getElementById('eth-buyfill').style.width=epct+'%';
  setText('eth-buypct',epct.toFixed(1)+'% Compra');
  setText('eth-sellpct',(100-epct).toFixed(1)+'% Venta');
  setText('eth-nc',ses.eth_compras);
  setText('eth-nv',ses.eth_ventas);

  // eth π levels
  if(e.niveles_pi&&e.niveles_pi.length){
    let html='';
    e.niveles_pi.forEach(([nm,val,dist])=>{
      const cls=val>e.precio?'lvl-pi':'lvl-sop';
      html+=`<span class="${cls}">${nm} $${fmt(val,0)}(${dist>=0?'+':''}${fmt(dist,0)})</span>`;
    });
    document.getElementById('eth-levels').innerHTML=html;
  }

  // ── NOTICIAS
  if(n.titulos&&n.titulos.length){
    setText('news-ticker',n.titulos.join(' ··· '));
  }
  const nsig=document.getElementById('news-signal');
  if(nsig){
    nsig.textContent=n.senal.replace('_NEWS','')+' ('+n.score.toFixed(2)+') '+n.confianza;
    nsig.className='news-signal '+(n.senal==='BULLISH_NEWS'?'news-bull':n.senal==='BEARISH_NEWS'?'news-bear':'news-neut');
  }

  // ── RESONANCIA
  const resEl=document.getElementById('res-tipo');
  let resClass='res-tipo ';
  if(r.tipo.includes('ALCISTA'))resClass+='res-alc';
  else if(r.tipo.includes('BAJISTA'))resClass+='res-baj';
  else if(r.tipo.includes('DIVERGENCIA'))resClass+='res-div';
  else resClass+='res-neu';
  if(resEl){resEl.className=resClass;resEl.textContent=r.tipo;}
  setText('res-fuerza',r.fuerza);

  // ── CONTEXTO
  const ctxEl=document.getElementById('ctx-final');
  let ctxClass='ctx-final ';
  if(ctx.final.includes('ALCISTA')||ctx.final.includes('BULLISH'))ctxClass+='ctx-alc';
  else if(ctx.final.includes('BAJISTA')||ctx.final.includes('BEARISH'))ctxClass+='ctx-baj';
  else ctxClass+='ctx-other';
  if(ctxEl){ctxEl.className=ctxClass;ctxEl.textContent=ctx.final;}
  setText('ctx-det',ctx.detalle);
}

// ── WEBSOCKET ─────────────────────────────────────────────────────────────────
let ws, retries=0;
function connectWS(){
  const proto=location.protocol==='https:'?'wss':'ws';
  ws=new WebSocket(`${proto}://${location.host}/ws`);
  ws.onopen=()=>{retries=0;};
  ws.onmessage=evt=>{
    try{
      const d=JSON.parse(evt.data);
      if(!d.ping) update(d);
    }catch(e){}
  };
  ws.onclose=()=>{
    const delay=Math.min(1000*2**retries,30000);
    retries++;
    setTimeout(connectWS,delay);
  };
  ws.onerror=()=>{ws.close()};
}

// ── INIT ──────────────────────────────────────────────────────────────────────
initWheel('btc-wheel');
initArc('eth-arc');
connectWS();

// live clock fallback
setInterval(()=>{
  const now=new Date();
  const t=now.toTimeString().slice(0,8);
  const el=document.getElementById('clock');
  if(el&&el.textContent==='--:--:--') el.textContent=t;
},1000);
</script>
</body>
</html>"""

# ── FastAPI ───────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_csvs()
    tasks = [
        asyncio.create_task(binance_ticker()),
        asyncio.create_task(binance_trades()),
        asyncio.create_task(bybit_ticker()),
        asyncio.create_task(bybit_trades()),
        asyncio.create_task(news_agent()),
    ]
    yield
    for t in tasks:
        t.cancel()
    try:
        guardar_sesion()
    except Exception:
        pass

app = FastAPI(lifespan=lifespan)

@app.get("/", response_class=HTMLResponse)
async def root():
    return HTMLResponse(HTML)

@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    ws_clients.add(websocket)
    try:
        while True:
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=45)
            except asyncio.TimeoutError:
                await websocket.send_text('{"ping":1}')
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        ws_clients.discard(websocket)

@app.get("/health")
async def health():
    return {"status":"ok","btc_ticks":btc["tick"],"eth_ticks":eth["tick"]}

# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("app:app", host="0.0.0.0", port=port, log_level="warning")
