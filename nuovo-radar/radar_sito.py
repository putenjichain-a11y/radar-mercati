#!/usr/bin/env python3
"""
radar_sito.py - aggiorna il sito Radar Mercati (https://putenjichain-a11y.github.io/radar-mercati/)

Gira sul PC, non in cloud: cosi' l'aggiornamento puo' essere ogni 15 minuti
senza consumare utilizzo di Claude.

Cosa fa, in ordine:
 1. prende i prezzi da Yahoo Finance (futures NQ/ES/GC, indici, titoli del Nasdaq 100)
 2. prende le news dal feed RSS di FinancialJuice
 3. prende le trimestrali dal calendario Nasdaq, riusando la watchlist e le
    convenzioni di Playbook/earnings_watch.py (se non raggiungibile, ripiega sul
    file trimestrali.json gia' nel vault)
 4. prende il calendario economico dal feed JSON di ForexFactory
 5. sostituisce il blocco <script id="dati"> dentro _radar/index.html
 5. fa commit e push su GitHub (il sito si aggiorna da solo in circa un minuto)

Se una fonte non risponde, quella sezione resta com'era: mai numeri inventati.

Uso:
    python radar_sito.py            aggiorna e pubblica
    python radar_sito.py --prova    scarica e stampa soltanto, senza toccare niente

Nota: il commit usa il nome e la mail gia' configurati in git su questo PC.
Se git si lamenta dell'identita', impostala una volta sola con:
    git config --global user.name "..."
    git config --global user.email "..."
"""
import json, os, re, sys, subprocess, time
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

import requests

QUI = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.normpath(os.path.join(QUI, "..", "_radar"))
PAGINA = os.path.join(REPO, "index.html")
# [23/11/2026] modello della pagina tenuto nel vault: ogni aggiornamento pubblica questo modello con i dati nuovi,
# cosi' le modifiche grafiche non vengono cancellate dal reset sul clone GitHub
MODELLO = os.path.join(QUI, "radar_pagina.html")
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/140.0 Safari/537.36"}

INDICI = [
    ("NQ=F", "Nasdaq 100 future", "futures"),
    ("ES=F", "S&P 500 future", "futures"),
    ("GC=F", "Oro future", "futures"),
    ("^NDX", "Nasdaq 100", "indice"),
    ("^GSPC", "S&P 500", "indice"),
    ("^VIX", "VIX volatilita'", "indice"),
    ("DX-Y.NYB", "Dollaro DXY", "indice"),
]

AZIONI = [
    ("AAPL","Apple"),("NVDA","NVIDIA"),("MSFT","Microsoft"),("AMZN","Amazon"),("MU","Micron"),
    ("AMD","Advanced Micro Devices"),("TSLA","Tesla"),("META","Meta Platforms"),("GOOGL","Alphabet"),
    ("WMT","Walmart"),("AVGO","Broadcom"),("COST","Costco"),("PLTR","Palantir"),("CSCO","Cisco"),
    ("INTC","Intel"),("AMAT","Applied Materials"),("LRCX","Lam Research"),("TXN","Texas Instruments"),
    ("PANW","Palo Alto Networks"),("NFLX","Netflix"),("AMGN","Amgen"),("LIN","Linde"),
    ("CRWD","CrowdStrike"),("GILD","Gilead"),("KLAC","KLA"),("PEP","PepsiCo"),("ADI","Analog Devices"),
    ("TMUS","T-Mobile"),("QCOM","Qualcomm"),("SHOP","Shopify"),("ISRG","Intuitive Surgical"),
    ("ASML","ASML"),("MRVL","Marvell"),("VRTX","Vertex Pharmaceuticals"),("SNDK","Sandisk"),
    ("APP","AppLovin"),("ADP","ADP"),("SBUX","Starbucks"),("BKNG","Booking"),("STX","Seagate"),
    ("MAR","Marriott"),("WDC","Western Digital"),("CEG","Constellation Energy"),("ADBE","Adobe"),
    ("REGN","Regeneron"),("CSX","CSX"),("INTU","Intuit"),("FTNT","Fortinet"),("MNST","Monster Beverage"),
    ("CTAS","Cintas"),("MRNA","Moderna"),("CMCSA","Comcast"),("CDNS","Cadence"),("SNPS","Synopsys"),
    ("MDLZ","Mondelez"),("ARM","Arm Holdings"),("ABNB","Airbnb"),("MELI","MercadoLibre"),
    ("ORLY","O'Reilly"),("ROST","Ross Stores"),("HON","Honeywell"),("AEP","American Electric Power"),
    ("DASH","DoorDash"),("MPWR","Monolithic Power"),("NXPI","NXP Semiconductors"),("FAST","Fastenal"),
    ("DDOG","Datadog"),("PCAR","PACCAR"),("IDXX","IDEXX"),("ADSK","Autodesk"),("LITE","Lumentum"),
    ("PDD","PDD Holdings"),("FANG","Diamondback Energy"),("CCEP","Coca-Cola Europacific"),
    ("XEL","Xcel Energy"),("PYPL","PayPal"),("KDP","Keurig Dr Pepper"),("BKR","Baker Hughes"),
    ("EXC","Exelon"),("ROP","Roper"),("TTWO","Take-Two"),("TRI","Thomson Reuters"),("PAYX","Paychex"),
    ("MSTR","Strategy"),("TER","Teradyne"),("WDAY","Workday"),("ALAB","Astera Labs"),
    ("GEHC","GE HealthCare"),("RKLB","Rocket Lab"),("ODFL","Old Dominion"),("MCHP","Microchip"),
    ("DXCM","DexCom"),("CPRT","Copart"),("NBIS","Nebius"),("AXON","Axon"),("CRWV","CoreWeave"),
    ("ALNY","Alnylam"),
    ("SPCX","SpaceX"),  # [25/11/2026] quotata dal 12/06, nel Nasdaq 100 dal 07/07/2026
    ("ANT","Anthropic"),  # [23/11/2026] quotata dal 19/11, non ancora nel Nasdaq 100
]
FUORI_NDX = {"ANT"}  # titoli seguiti ma non nell'indice: esclusi dai punti del Nasdaq e dall'ampiezza

# [23/11/2026] settore di ogni titolo, per la heatmap e il filtro del sito
SETTORI = {
    "Semiconduttori": "NVDA MU AMD AVGO INTC AMAT LRCX TXN KLAC ADI QCOM ASML MRVL MPWR NXPI ARM MCHP TER ALAB",
    "Hardware e storage": "AAPL CSCO STX WDC SNDK LITE",
    "Intelligenza artificiale": "ANT NBIS CRWV",
    "Software e cloud": "MSFT PLTR PANW CRWD ADBE INTU FTNT CDNS SNPS DDOG ADSK WDAY APP SHOP ROP MSTR",
    "Internet, media e telecom": "GOOGL META NFLX TTWO CMCSA TMUS",
    "Commercio e consumi": "AMZN TSLA WMT COST SBUX BKNG MAR ABNB MELI ORLY ROST DASH PDD",
    "Alimentari e bevande": "PEP MDLZ MNST KDP CCEP",
    "Salute": "AMGN GILD ISRG VRTX REGN MRNA IDXX GEHC DXCM ALNY",
    "Industria e servizi": "HON CSX CTAS PCAR FAST ODFL CPRT ADP PAYX AXON LIN TRI PYPL",
    "Spazio": "SPCX RKLB",
    "Energia e utility": "CEG AEP XEL EXC FANG BKR",
}
SETTORE_DI = {t: k for k, v in SETTORI.items() for t in v.split()}
STORICO = os.path.join(QUI, "radar_storico.json")


def ora_z(ts=None):
    d = datetime.fromtimestamp(ts, timezone.utc) if ts else datetime.now(timezone.utc)
    return d.strftime("%Y-%m-%dT%H:%M:%SZ")


def quota(sym, prepost=False):
    """Un simbolo da Yahoo Finance. None se non risponde o se i dati non tornano.
    [23/11/2026] con prepost=True aggiunge il movimento di pre-market (prima delle 15:30 italiane)
    o di after-hours (dopo le 22:00), calcolato sulle barre a 5 minuti fuori dalla sessione regolare."""
    try:
        r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + sym,
                         params={"interval": "5m", "range": "1d", "includePrePost": "true" if prepost else "false"},
                         headers=UA, timeout=20)
        r.raise_for_status()
        res = r.json()["chart"]["result"][0]
        m = res["meta"]
    except Exception:
        return None
    last = m.get("regularMarketPrice")
    prev = m.get("chartPreviousClose") or m.get("previousClose")
    if last is None or not prev:
        return None
    d = {"last": round(float(last), 2), "pct": round((float(last) / float(prev) - 1) * 100, 2),
         "t": m.get("regularMarketTime")}
    lo, hi = m.get("regularMarketDayLow"), m.get("regularMarketDayHigh")
    if lo and hi:
        d["low"], d["high"] = round(float(lo), 2), round(float(hi), 2)
    if m.get("regularMarketVolume"):
        d["vol"] = int(m["regularMarketVolume"])
    if m.get("fiftyTwoWeekHigh") and m.get("fiftyTwoWeekLow"):
        d["h52"], d["l52"] = round(float(m["fiftyTwoWeekHigh"]), 2), round(float(m["fiftyTwoWeekLow"]), 2)
    if prepost:
        try:
            ctp = m.get("currentTradingPeriod") or {}
            reg = ctp.get("regular") or {}
            d["reg"] = (reg.get("start"), reg.get("end"))
            ts = res.get("timestamp") or []
            cl = res["indicators"]["quote"][0].get("close") or []
            barre = [(t, c) for t, c in zip(ts, cl) if c is not None]
            ora, tipo, sel = time.time(), None, []
            if reg.get("start") and ora < reg["start"]:
                tipo, sel = "pre", [b for b in barre if b[0] < reg["start"]]
            elif reg.get("end") and ora >= reg["end"]:
                tipo, sel = "post", [b for b in barre if b[0] >= reg["end"]]
            # [23/11/2026] gap di apertura: prima barra della seduta contro la chiusura di ieri,
            # e quanto del gap e' gia' stato richiuso dal prezzo (0 = per niente, 1 = chiuso del tutto)
            if reg.get("start") and reg.get("end"):
                q5 = res["indicators"]["quote"][0]
                sed = [(t, o, h, l) for t, o, h, l in zip(ts, q5.get("open") or [], q5.get("high") or [], q5.get("low") or [])
                       if reg["start"] <= t < reg["end"] and None not in (o, h, l)]
                if sed:
                    ap = float(sed[0][1])
                    g = ap / float(prev) - 1
                    if abs(g) >= 0.001:
                        if g > 0:
                            fill = (ap - min(x[3] for x in sed)) / (ap - float(prev))
                        else:
                            fill = (max(x[2] for x in sed) - ap) / (float(prev) - ap)
                        d["gap"] = {"pct": round(g * 100, 2), "open": round(ap, 2), "prev": round(float(prev), 2),
                                    "fill": round(max(0.0, min(1.0, fill)), 2)}
            if tipo and sel:
                t, c = sel[-1]
                d["ext"] = {"tipo": tipo, "last": round(float(c), 2),
                            "pct": round((float(c) / float(last) - 1) * 100, 2), "t": ora_z(t)}
        except Exception:
            pass
    return d


PV = {}  # [24/11/2026] barre a 5 minuti con livello PVSRA, scritte in _radar/pv.json per il grafico al clic


def ema(vals, n):
    k, e, out = 2 / (n + 1), None, []
    for v in vals:
        e = v if e is None else v * k + e * (1 - k)
        out.append(e)
    return out


def pvsra(sym, lungo=False):
    """[24/11/2026] Candele vettoriali PVSRA sulle barre a 5 minuti degli ultimi 2 giorni (solo seduta regolare).
    Stessa logica dell'indicatore su TradingView: media = volumi delle 10 barre prima;
    200% se volume >= 2 x media oppure volume x range >= il massimo delle 10 barre prima; 150% se volume >= 1,5 x media.
    Ritorna (barre compatte, ultima candela chiusa) oppure None."""
    try:
        r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + sym,
                         params={"interval": "5m", "range": "5d" if lungo else "2d", "includePrePost": "false"}, headers=UA, timeout=20)
        r.raise_for_status()
        res = r.json()["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        rows = [(t, o, h, l, c, v) for t, o, h, l, c, v in zip(res.get("timestamp") or [], q.get("open") or [], q.get("high") or [],
                                                                  q.get("low") or [], q.get("close") or [], q.get("volume") or [])
                if None not in (o, h, l, c)]
    except Exception:
        return None
    if len(rows) < 12:
        return None
    out = []
    for i, (t, o, h, l, c, v) in enumerate(rows):
        v = v or 0
        lv = 0
        if i >= 10 and v > 0:
            prima = rows[i - 10:i]
            media = sum((x[5] or 0) for x in prima) / 10
            pmax = max((x[5] or 0) * (x[2] - x[3]) for x in prima)
            if (media > 0 and v >= media * 2) or (pmax > 0 and v * (h - l) >= pmax):
                lv = 2
            elif media > 0 and v >= media * 1.5:
                lv = 1
        out.append((t, o, h, l, c, lv * 2 + (1 if c >= o else 0), v))
    out = out[-1400:] if lungo else out[-170:]  # [25/11/2026] indici e futures: 5 giorni per i timeframe 15m e 1h
    dec = 4 if out[-1][4] < 10 else 2
    t0 = out[0][0]
    barre = {"t0": t0, "b": [[(t - t0) // 60, round(o, dec), round(h, dec), round(l, dec), round(c, dec), k, int(v)] for t, o, h, l, c, k, v in out]}
    ora = time.time()
    chiuse = [b for b in out if b[0] + 300 <= ora]
    ult = None
    if chiuse and ora - chiuse[-1][0] <= 3900 and chiuse[-1][5] >= 2:
        b = chiuse[-1]
        ult = {"l": 200 if b[5] >= 4 else 150, "d": "su" if b[5] % 2 else "giu", "t": ora_z(b[0])}
    return barre, ult


def barre_semplici(sym, intervallo, periodo, quante):
    """[25/11/2026] Barre OHLCV per il grafico del radar (1 minuto o giornaliere): {"t0", "b": [[minuti da t0, o, h, l, c, v]]}."""
    try:
        r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + sym,
                         params={"interval": intervallo, "range": periodo, "includePrePost": "false"}, headers=UA, timeout=20)
        r.raise_for_status()
        res = r.json()["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        rows = [(t, o, h, l, c, v or 0) for t, o, h, l, c, v in zip(res.get("timestamp") or [], q.get("open") or [], q.get("high") or [],
                                                                       q.get("low") or [], q.get("close") or [], q.get("volume") or [])
                if None not in (o, h, l, c)][-quante:]
    except Exception:
        return None
    if len(rows) < 5:
        return None
    dec = 4 if rows[-1][4] < 10 else 2
    t0 = rows[0][0]
    return {"t0": t0, "b": [[(t - t0) // 60, round(o, dec), round(h, dec), round(l, dec), round(c, dec), int(v)] for t, o, h, l, c, v in rows]}


def file_grafici(simboli):
    """[25/11/2026] pv1m.json (1 minuto, solo NQ ES oro, ogni giro) e pvd.json (giornaliero, tutti, al massimo una volta l'ora)."""
    uno = {}
    for s in ("NQ=F", "ES=F", "GC=F"):
        x = barre_semplici(s, "1m", "2d", 700)
        if x:
            uno[s] = x
    if uno:
        open(os.path.join(REPO, "pv1m.json"), "w", encoding="utf-8").write(json.dumps({"aggiornato": ora_z(), "s": uno}, separators=(",", ":")))
    pd = os.path.join(REPO, "pvd.json")
    if not os.path.exists(pd) or time.time() - os.path.getmtime(pd) > 3600:
        with ThreadPoolExecutor(max_workers=8) as ex:
            gg = list(ex.map(lambda s: barre_semplici(s, "1d", "1y", 250), simboli))
        dd = {s: x for s, x in zip(simboli, gg) if x}
        if len(dd) > 10:
            open(pd, "w", encoding="utf-8").write(json.dumps({"aggiornato": ora_z(), "s": dd}, separators=(",", ":")))


def capitalizzazioni():
    """[23/11/2026] Numero di azioni dal screener Nasdaq (capitalizzazione / ultimo prezzo):
    la capitalizzazione mostrata = azioni x prezzo attuale. None se il Nasdaq non risponde."""
    try:
        r = requests.get("https://api.nasdaq.com/api/screener/stocks",
                         params={"tableonly": "true", "limit": "10000", "download": "true"},
                         headers=dict(UA, Accept="application/json"), timeout=30)
        r.raise_for_status()
        righe = r.json()["data"]["rows"]
    except Exception:
        return None
    azioni = {}
    for x in righe:
        try:
            cap = float(str(x.get("marketCap", "")).replace(",", ""))
            px = float(str(x.get("lastsale", "")).replace("$", "").replace(",", ""))
        except ValueError:
            continue
        if cap > 0 and px > 0:
            azioni[str(x.get("symbol", "")).upper()] = cap / px
    return azioni or None


def prezzi():
    simboli = [(s, n, g) for s, n, g in INDICI] + [(s, n, "azione") for s, n in AZIONI]
    with ThreadPoolExecutor(max_workers=8) as ex:
        dati = list(ex.map(lambda x: quota(x[0], prepost=(x[2] == "azione")), simboli))
        pvs = list(ex.map(lambda x: pvsra(x[0], lungo=(x[2] != "azione")), simboli))
    PV.clear()
    for (sym, _n, _g), pv in zip(simboli, pvs):
        if pv:
            PV[sym] = pv[0]
    pv_ult = {sym: pv[1] for (sym, _n, _g), pv in zip(simboli, pvs) if pv and pv[1]}
    n_az = capitalizzazioni() or {}
    st = storico()
    items, ultimo = [], 0
    for (sym, nome, gruppo), q in zip(simboli, dati):
        if not q:
            continue
        it = {"sym": sym, "nome": nome, "gruppo": gruppo, "last": q["last"], "pct": q["pct"]}
        if "low" in q:
            it["low"], it["high"] = q["low"], q["high"]
        for k in ("vol", "h52", "l52", "ext", "gap"):
            if k in q:
                it[k] = q[k]
        if sym in pv_ult:
            it["pv"] = pv_ult[sym]
        if gruppo == "azione" and sym.upper() in n_az:
            it["cap"] = round(n_az[sym.upper()] * q["last"])
        if gruppo == "azione":
            it["settore"] = SETTORE_DI.get(sym, "Altro")
            if sym in FUORI_NDX:
                it["ndx"] = False
            rv = vol_relativo(q, st.get(sym))
            if rv:
                it["rvol"] = rv
        items.append(it)
        ultimo = max(ultimo, q.get("t") or 0)
    if len(items) < 10:
        return None
    return {"aggiornato": ora_z(ultimo) if ultimo else ora_z(),
            "fonte": "Yahoo Finance", "items": items}


def storico():
    """[23/11/2026] Chiusure e volumi giornalieri degli ultimi 3 mesi, scaricati una volta al giorno
    (file radar_storico.json): servono per il volume relativo e per la reazione alle trimestrali."""
    oggi = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    try:
        c = json.load(open(STORICO, encoding="utf-8"))
        if c.get("giorno") == oggi and c.get("dati"):
            return c["dati"]
    except Exception:
        c = {}

    def uno(sym):
        try:
            r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + sym,
                             params={"interval": "1d", "range": "3mo"}, headers=UA, timeout=20)
            r.raise_for_status()
            res = r.json()["chart"]["result"][0]
            q = res["indicators"]["quote"][0]
            righe = [(datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d"), cl, v)
                     for t, cl, v in zip(res.get("timestamp") or [], q.get("close") or [], q.get("volume") or [])
                     if cl is not None]
            return sym, {"d": [x[0] for x in righe], "c": [round(x[1], 2) for x in righe], "v": [x[2] or 0 for x in righe]}
        except Exception:
            return sym, None

    with ThreadPoolExecutor(max_workers=8) as ex:
        dati = {s: v for s, v in ex.map(lambda a: uno(a[0]), AZIONI) if v}
    if len(dati) < 10:
        return c.get("dati") or {}
    try:
        json.dump({"giorno": oggi, "dati": dati}, open(STORICO, "w", encoding="utf-8"))
    except OSError:
        pass
    return dati


def vol_relativo(q, h):
    """Volume di oggi rispetto alla media dei 20 giorni prima, in proporzione al tempo di seduta passato.
    Stima: la seduta non scambia in modo uniforme (molto volume in apertura e in chiusura)."""
    if not h or not q.get("vol"):
        return None
    giorno_q = datetime.fromtimestamp(q.get("t") or time.time(), timezone.utc).strftime("%Y-%m-%d")
    vols = [v for d, v in zip(h["d"], h["v"]) if d < giorno_q and v][-20:]
    if len(vols) < 10:
        return None
    media = sum(vols) / len(vols)
    frac = 1.0
    ini, fine = q.get("reg") or (None, None)
    if ini and fine and ini <= time.time() < fine:
        frac = max(0.05, (time.time() - ini) / (fine - ini))
    return round(q["vol"] / (media * frac), 2)


def livelli():
    """[23/11/2026] Livelli chiave di NQ ed ES dalle barre a 5 minuti degli ultimi 5 giorni (orari di New York):
    seduta di ieri 09:30-16:00 (massimo, minimo, chiusura), notte 18:00-09:30, Asia 20:00-00:00,
    Londra 02:00-05:00, apertura di New York 09:30."""
    from datetime import timedelta
    out = {}
    for sym in ("NQ=F", "ES=F"):
        try:
            r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + sym,
                             params={"interval": "5m", "range": "5d", "includePrePost": "true"}, headers=UA, timeout=20)
            r.raise_for_status()
            res = r.json()["chart"]["result"][0]
            off = int(res["meta"].get("gmtoffset") or -18000)
            q = res["indicators"]["quote"][0]
            barre = []
            for t, o, h, l, c, v in zip(res.get("timestamp") or [], q["open"], q["high"], q["low"], q["close"], q.get("volume") or []):
                if None in (o, h, l, c):
                    continue
                et = datetime.fromtimestamp(t + off, timezone.utc).replace(tzinfo=None)
                barre.append((et, (et + timedelta(hours=6)).date(), o, h, l, c, v or 0, t))
        except Exception:
            continue
        if not barre:
            continue
        oggi = barre[-1][1]
        minuti = lambda b: b[0].hour * 60 + b[0].minute

        def hl(sel):
            return {"h": round(max(b[3] for b in sel), 2), "l": round(min(b[4] for b in sel), 2)} if sel else None
        rth = lambda k: [b for b in barre if b[1] == k and b[0].date() == k and 570 <= minuti(b) < 960]
        prec = sorted({b[1] for b in barre if b[1] < oggi and rth(b[1])})
        L = {"giorno": oggi.isoformat()}
        if prec:
            ieri = rth(prec[-1])
            L["ieri"] = dict(hl(ieri), c=round(ieri[-1][5], 2))
        notte = [b for b in barre if b[1] == oggi and not (b[0].date() == oggi and minuti(b) >= 570)]
        L["notte"] = hl(notte)
        L["asia"] = hl([b for b in barre if b[1] == oggi and b[0].date() < oggi and minuti(b) >= 1200])
        L["londra"] = hl([b for b in barre if b[1] == oggi and b[0].date() == oggi and 120 <= minuti(b) < 300])
        apre = [b for b in barre if b[1] == oggi and b[0].date() == oggi and minuti(b) == 570]
        if apre:
            L["apertura_ny"] = round(apre[0][2], 2)
        oggi_rth = rth(oggi)
        if oggi_rth:
            L["oggi"] = hl(oggi_rth)
        L["ultimo"] = round(barre[-1][5], 2)
        # [24/11/2026] Brinks, candele vettoriali non recuperate, ADR
        try:
            lv = livelli_pvsra(barre)
            L["brinks"] = [x for x in (brinks(barre, lv, oggi, 225, "Brinks 09:45"), brinks(barre, lv, oggi, 585, "Brinks 15:45")) if x]
            L["vettoriali"] = vettoriali_aperte(barre, lv)
            oggi_tutto = [b for b in barre if b[1] == oggi]
            a = adr(sym)
            if a and oggi_tutto:
                rng = max(b[3] for b in oggi_tutto) - min(b[4] for b in oggi_tutto)
                L["adr"] = {"media": round(a, 2), "oggi": round(rng, 2), "pct": round(rng / a * 100)}
        except Exception as e:  # noqa: BLE001
            print("extra livelli non calcolati per", sym, e)
        out[sym] = {k: v for k, v in L.items() if v is not None}
    return {"aggiornato": ora_z(), "fonte": "Yahoo Finance, barre a 5 minuti", "items": out} if out else None


def livelli_pvsra(barre):
    """[24/11/2026] Livello PVSRA (200/150/0) di ogni barra (stessa logica dell'indicatore)."""
    lv = [0] * len(barre)
    for i in range(10, len(barre)):
        v, h, l = barre[i][6], barre[i][3], barre[i][4]
        prima = barre[i - 10:i]
        media = sum(b[6] for b in prima) / 10
        pmax = max(b[6] * (b[3] - b[4]) for b in prima)
        if v > 0 and ((media > 0 and v >= media * 2) or (pmax > 0 and v * (h - l) >= pmax)):
            lv[i] = 200
        elif v > 0 and media > 0 and v >= media * 1.5:
            lv[i] = 150
    return lv


def brinks(barre, lv, giorno, inizio, nome):
    """[24/11/2026] Candela Brinks da 15 minuti (inizio in minuti dalla mezzanotte di New York: 225 = 03:45, 585 = 09:45).
    Forma (hammer / inverted hammer come nello script MomBande), candela vettoriale dentro, rottura in chiusura
    e possibile seconda gamba di una M o di una W (estremo del Brinks entro lo 0,12% dell'estremo delle 2 ore prima)."""
    mins = lambda b: b[0].hour * 60 + b[0].minute
    sel = [i for i, b in enumerate(barre) if b[0].date() == giorno and inizio <= mins(b) < inizio + 15]
    if not sel:
        return None
    ultimo = sel[-1]
    completo = ultimo + 1 < len(barre)
    o, c = barre[sel[0]][2], barre[ultimo][5]
    h, l = max(barre[i][3] for i in sel), min(barre[i][4] for i in sel)
    rng = h - l
    up, dn = h - max(o, c), min(o, c) - l
    forma = ""
    if rng > 0:
        if dn >= 0.5 * rng and up <= 0.2 * rng:
            forma = "hammer"
        elif up >= 0.5 * rng and dn <= 0.2 * rng:
            forma = "inverted hammer"
    x = {"nome": nome, "h": round(h, 2), "l": round(l, 2), "o": round(o, 2), "c": round(c, 2), "forma": forma,
         "vettoriale": any(lv[i] == 200 for i in sel), "t0": barre[sel[0]][7], "t1": barre[ultimo][7] + 300, "completo": completo}
    for b in barre[ultimo + 1:]:
        if b[5] > h:
            x["rottura"], x["rottura_t"] = "sopra", b[7] + 300
            break
        if b[5] < l:
            x["rottura"], x["rottura_t"] = "sotto", b[7] + 300
            break
    prima = [b for b in barre[max(0, sel[0] - 24):sel[0]]]
    if prima and c:
        tol = 0.0012 * c
        bh = max(prima, key=lambda b: b[3])
        bl = min(prima, key=lambda b: b[4])
        if abs(h - bh[3]) <= tol and c < o:
            x["mw"] = "M"
            x["mw_t"] = bh[7]
        elif abs(l - bl[4]) <= tol and c > o:
            x["mw"] = "W"
            x["mw_t"] = bl[7]
    return x


def vettoriali_aperte(barre, lv, quante=8):
    """[24/11/2026] Candele vettoriali 200% che il prezzo non ha ancora recuperato.
    Zona = corpo della candela. Rialzista recuperata quando il prezzo torna fino alla base del corpo;
    ribassista recuperata quando torna fino alla cima del corpo."""
    out = []
    for i, b in enumerate(barre):
        if lv[i] != 200:
            continue
        lo, hi = min(b[2], b[5]), max(b[2], b[5])
        if hi - lo <= 0:
            continue
        if i > 0 and b[7] - barre[i - 1][7] > 3600:  # prima barra dopo una pausa (riapertura, weekend): e' un gap, non una vettoriale
            continue
        su = b[5] > b[2]
        dopo = barre[i + 1:]
        if su and any(x[4] <= lo for x in dopo):
            continue
        if not su and any(x[3] >= hi for x in dopo):
            continue
        out.append({"t": b[7], "dir": "su" if su else "giu", "lo": round(lo, 2), "hi": round(hi, 2)})
    return out[-quante:]


def adr(sym, giorni=14):
    """[24/11/2026] Range medio giornaliero (massimo - minimo) delle ultime 14 giornate chiuse, barre giornaliere Yahoo."""
    try:
        r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + sym,
                         params={"interval": "1d", "range": "2mo"}, headers=UA, timeout=20)
        r.raise_for_status()
        res = r.json()["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        rg = [h - l for h, l in zip(q["high"], q["low"]) if h is not None and l is not None]
    except Exception:
        return None
    rg = rg[:-1][-giorni:]  # l'ultima e' la giornata in corso
    return sum(rg) / len(rg) if len(rg) >= 5 else None


def brinks_telegram(liv):
    """[24/11/2026] Avviso Telegram quando si chiude un Brinks di NQ o ES che e' un pin, ha una candela vettoriale
    o fa la possibile seconda gamba di una M/W. Una volta sola per Brinks (stato in radar_brinks_state.json)."""
    stato_p = os.path.join(QUI, "radar_brinks_state.json")
    try:
        inviati = set(json.load(open(stato_p, encoding="utf-8")))
    except Exception:
        inviati = set()
    righe, nuovi = [], []
    ora = time.time()
    for sym, l in ((liv or {}).get("items") or {}).items():
        for b in l.get("brinks") or []:
            k = "%s-%s" % (sym, b["t0"])
            if not b.get("completo") or k in inviati or ora - b["t1"] > 5400:
                continue
            if not (b.get("forma") or b.get("vettoriale") or b.get("mw")):
                continue
            tag = [t for t in (b.get("forma"), "vettoriale" if b.get("vettoriale") else "") if t]
            mw = ("\npossibile seconda gamba di una " + b["mw"]) if b.get("mw") else ""
            nf = lambda v: ("%.2f" % v).replace(".", ",")
            righe.append("%s %s: %s\nmax %s · min %s%s" % (b["nome"], sym.replace("=F", ""), " · ".join(tag) or "-", nf(b["h"]), nf(b["l"]), mw))
            nuovi.append(k)
    if not righe:
        return
    msg = "\n\n".join(righe)
    inviato = False
    try:
        from telegram_report_notify import load_telegram_secrets, send_telegram_message
        token, chat_id = load_telegram_secrets(os.path.dirname(QUI))
        if token and chat_id:
            inviato, _err = send_telegram_message(token, chat_id, msg)
    except Exception as e:  # noqa: BLE001
        print("Telegram Brinks non disponibile:", e)
    if not inviato:
        try:
            from telegram_outbox import append_to_outbox
            append_to_outbox("radar_brinks", "Brinks", msg, priority="fascia_oro")
            inviato = True
        except Exception as e:  # noqa: BLE001
            print("coda Telegram non disponibile:", e)
    if inviato:
        json.dump(sorted(inviati | set(nuovi))[-200:], open(stato_p, "w", encoding="utf-8"))
        print("Brinks su Telegram:", ", ".join(nuovi))


def reazioni(D, st):
    """[23/11/2026] Per le trimestrali gia' uscite: di quanto si e' mosso il titolo dopo i conti.
    Dopo la chiusura: chiusura del giorno dopo contro chiusura del giorno dei conti.
    Pre-apertura: chiusura del giorno dei conti contro quella del giorno prima.
    Se il giorno della reazione e' oggi uso il prezzo attuale (anche pre-market)."""
    prezzi = {x["sym"]: x for x in (D.get("prezzi") or {}).get("items", [])}
    ora = ora_z()
    for e in (D.get("trimestrali") or {}).get("items", []):
        if e.get("t", "") > ora or e.get("sym") not in st:
            continue
        h, px = st[e["sym"]], prezzi.get(e["sym"])
        giorno = e["t"][:10]
        if e.get("quando") == "dopo la chiusura":
            base = [c for d, c in zip(h["d"], h["c"]) if d <= giorno]
            dopo = [c for d, c in zip(h["d"], h["c"]) if d > giorno]
        else:
            base = [c for d, c in zip(h["d"], h["c"]) if d < giorno]
            dopo = [c for d, c in zip(h["d"], h["c"]) if d >= giorno]
        if not base:
            continue
        b = base[-1]
        if dopo:
            a, stato = dopo[0], "chiusura"
        elif px:
            a = px["ext"]["last"] if px.get("ext") else px["last"]
            stato = "in corso"
        else:
            continue
        e["reazione"] = {"pct": round((a / b - 1) * 100, 2), "stato": stato}


def news():
    try:
        r = requests.get("https://www.financialjuice.com/feed.ashx", params={"xy": "rss"},
                         headers=UA, timeout=20)
        r.raise_for_status()
        xml = r.text
    except Exception:
        return None
    from email.utils import parsedate_to_datetime
    out, visti = [], set()
    for m in re.finditer(r"<item>(.*?)</item>", xml, re.S):
        blocco = m.group(1)
        t = re.search(r"<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</title>", blocco, re.S)
        d = re.search(r"<pubDate>(.*?)</pubDate>", blocco, re.S)
        if not t or not d:
            continue
        titolo = re.sub(r"\s+", " ", t.group(1)).strip()
        titolo = re.sub(r"^FinancialJuice:\s*", "", titolo)
        if not titolo or titolo in visti:
            continue
        visti.add(titolo)
        try:
            quando = parsedate_to_datetime(d.group(1).strip()).astimezone(timezone.utc)
        except Exception:
            continue
        out.append({"t": quando.strftime("%Y-%m-%dT%H:%M:%SZ"), "titolo": titolo})
        if len(out) >= 30:
            break
    if not out:
        return None
    return {"aggiornato": out[0]["t"], "fonte": "FinancialJuice", "items": out}


def calendario():
    eventi, adesso = [], datetime.now(timezone.utc)
    for f in ("ff_calendar_thisweek.json", "ff_calendar_nextweek.json"):
        try:
            r = requests.get("https://nfs.faireconomy.media/" + f, headers=UA, timeout=20)
            r.raise_for_status()
            dati = r.json()
        except Exception:
            continue
        for e in dati:
            if str(e.get("impact", "")).lower() not in ("high", "medium"):
                continue
            try:
                quando = datetime.fromisoformat(e["date"]).astimezone(timezone.utc)
            except Exception:
                continue
            if quando <= adesso:
                continue
            eventi.append({"t": quando.strftime("%Y-%m-%dT%H:%M:%SZ"),
                           "paese": e.get("country", ""), "titolo": e.get("title", ""),
                           "impatto": e.get("impact", ""), "forecast": e.get("forecast", "") or "",
                           "previous": e.get("previous", "") or ""})
    if not eventi:
        return None
    eventi.sort(key=lambda x: x["t"])
    return {"aggiornato": ora_z(), "fonte": "ForexFactory", "items": eventi[:60]}


def _mappa_trimestrali(lista):
    out = []
    for e in lista or ():
        try:
            quando = datetime.fromisoformat(e["date"]).astimezone(timezone.utc)
        except Exception:
            continue
        nome = re.sub(r"^Trimestrale\s+", "", e.get("title", "") or "")
        nome = re.sub(r"\s*\([A-Z.\-]+\)\s*$", "", nome).strip()
        t = e.get("timing", "")
        out.append({"t": quando.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "sym": e.get("symbol", "") or "", "nome": nome,
                    "gruppo": e.get("group", "") or "", "impatto": e.get("impact", "") or "",
                    "atteso": e.get("forecast", "") or "", "precedente": e.get("previous", "") or "",
                    "effettivo": e.get("actual", "") or "",
                    "quando": "dopo la chiusura" if t == "after" else ("pre-apertura" if t == "before" else "")})
    out.sort(key=lambda x: x["t"])
    return out


def _trimestrali_da_file():
    f = os.path.normpath(os.path.join(QUI, "..", "Analisi Macro", "Calendario Trimestrali", "trimestrali.json"))
    try:
        d = json.load(open(f, encoding="utf-8"))
    except Exception:
        return None
    items = _mappa_trimestrali(d.get("events"))
    if not items:
        return None
    return {"aggiornato": d.get("updated") or ora_z(), "fonte": "calendario Nasdaq", "items": items[:40]}


def trimestrali():
    """Calendario trimestrali. Prima prova la fonte viva, poi il file del vault."""
    from datetime import date, timedelta
    try:
        for d in (os.path.normpath(os.path.join(QUI, "..", "Playbook")), QUI):
            if d not in sys.path:
                sys.path.insert(0, d)
        import earnings_watch as ew
    except Exception as e:  # noqa: BLE001
        print("trimestrali: earnings_watch non importabile:", e)
        return _trimestrali_da_file()

    def giorno_nasdaq(g):  # [25/11/2026] con requests e gli stessi header del screener (urllib veniva rifiutato)
        r = requests.get(ew.API.format(d=g.isoformat()), headers=dict(UA, Accept="application/json, text/plain, */*",
                         Origin="https://www.nasdaq.com", Referer="https://www.nasdaq.com/"), timeout=20)
        r.raise_for_status()
        return ((r.json() or {}).get("data") or {}).get("rows") or []
    # [23/11/2026] watchlist allargata a tutti i titoli seguiti dal radar (impatto medio se non gia' presenti)
    for sym, nome in AZIONI:
        ew.WATCHLIST.setdefault(sym, (nome, "Medium", SETTORE_DI.get(sym, "Nasdaq 100")))
    grezzi = []
    try:
        oggi = ew.oggi_italia(datetime.now(timezone.utc))
    except Exception:
        oggi = date.today()
    errori = []
    for i in range(-10, 8):  # [23/11/2026] anche i 10 giorni passati, per la reazione ai conti
        g = oggi + timedelta(days=i)
        try:
            grezzi += ew.rows_to_events(g, giorno_nasdaq(g))
        except Exception as e:  # noqa: BLE001
            errori.append("%s %s" % (g, str(e)[:80]))
    items = _mappa_trimestrali(grezzi)
    if errori:
        print("trimestrali: %d giorni non letti, es. %s" % (len(errori), errori[0]))
    if not items:
        print("trimestrali: nessun evento dal Nasdaq, uso il file del vault")
        return _trimestrali_da_file()
    return {"aggiornato": ora_z(), "fonte": "calendario Nasdaq", "items": items[:60]}


def git(*a):
    return subprocess.run(("git", "-C", REPO) + a, capture_output=True, text=True)


BLOCCO = re.compile(r'(<script id="dati" type="application/json">)(.*?)(</script>)', re.S)


def main():
    prova = "--prova" in sys.argv
    if not prova and os.path.isdir(os.path.join(REPO, ".git")):
        # allinea il clone a GitHub: il contenuto viene comunque riscritto qui sotto
        git("fetch", "--quiet", "origin", "main")
        git("reset", "--quiet", "--hard", "origin/main")
    if not os.path.exists(PAGINA):
        sys.exit("Non trovo " + PAGINA + " - clona prima il repository radar-mercati li' dentro.")
    html = open(PAGINA, encoding="utf-8").read()
    m = BLOCCO.search(html)
    if not m:
        sys.exit("Non trovo il blocco dati dentro index.html.")
    D = json.loads(m.group(2))
    if os.path.exists(MODELLO):
        mod = open(MODELLO, encoding="utf-8").read()
        mm = BLOCCO.search(mod)
        if mm:
            html, m = mod, mm

    falliti = []
    vecchi_cap = {x["sym"]: x["cap"] for x in (D.get("prezzi") or {}).get("items", []) if x.get("cap")}
    for chiave, funzione in (("prezzi", prezzi), ("news", news), ("livelli", livelli),
                             ("trimestrali", trimestrali), ("calendario", calendario)):
        nuovo = funzione()
        if nuovo:
            D[chiave] = nuovo
        else:
            falliti.append(chiave)
    D["aggiornato"] = ora_z()
    if not prova:
        try:
            brinks_telegram(D.get("livelli"))
        except Exception as e:  # noqa: BLE001
            print("Brinks Telegram non riuscito:", e)
    try:
        reazioni(D, storico())
    except Exception as e:  # noqa: BLE001
        print("reazioni trimestrali non calcolate:", e)
    for x in (D.get("prezzi") or {}).get("items", []):  # se il Nasdaq non ha risposto tengo la capitalizzazione precedente
        if x.get("gruppo") == "azione" and "cap" not in x and x["sym"] in vecchi_cap:
            x["cap"] = vecchi_cap[x["sym"]]
    if not prova:  # [23/12/2026] mappa del mercato: S&P 500 e Nasdaq 100 (heatmap.json)
        try:
            import radar_heatmap
            radar_heatmap.aggiorna(REPO, D, [a for a in AZIONI if a[0] not in FUORI_NDX], SETTORE_DI)
        except Exception as e:  # noqa: BLE001
            print("mappa del mercato non aggiornata:", e)

    p = D.get("prezzi", {})
    print("prezzi:  %d simboli, dato delle %s" % (len(p.get("items", [])), p.get("aggiornato", "?")))
    print("news:    %d titoli" % len(D.get("news", {}).get("items", [])))
    print("trimest: %d in arrivo" % len(D.get("trimestrali", {}).get("items", [])))
    print("eventi:  %d in calendario" % len(D.get("calendario", {}).get("items", [])))
    if falliti:
        print("NON aggiornate, fonte non raggiungibile: " + ", ".join(falliti))
    if prova:
        print("\n--prova: non ho scritto niente.")
        for it in D.get("prezzi", {}).get("items", [])[:10]:
            e = it.get("ext")
            print("   %-6s %10.2f  %+6.2f%%  cap %-8s %s  %s" % (it["sym"], it["last"], it["pct"],
                  ("%.0fB" % (it["cap"] / 1e9)) if it.get("cap") else "-",
                  ("%s %+.2f%%" % (e["tipo"], e["pct"])) if e else "", it["nome"]))
        return

    testo = json.dumps(D, ensure_ascii=False, separators=(",", ":"))
    open(PAGINA, "w", encoding="utf-8").write(html[:m.start(2)] + testo + html[m.end(2):])
    if PV:
        open(os.path.join(REPO, "pv.json"), "w", encoding="utf-8").write(
            json.dumps({"aggiornato": ora_z(), "s": PV}, separators=(",", ":")))
        try:
            file_grafici(list(PV.keys()))
        except Exception as e:  # noqa: BLE001
            print("grafici 1m/giornaliero non aggiornati:", e)

    if os.path.exists(os.path.join(REPO, "heatmap.json")):
        git("add", "heatmap.json")
    git("add", "pv.json", "pv1m.json", "pvd.json")
    if git("diff", "--cached", "--quiet").returncode or git("diff", "--quiet").returncode:
        git("add", "index.html", "pv.json", "pv1m.json", "pvd.json")
        c = git("commit", "-m", "Dati aggiornati " + datetime.now().strftime("%d/%m %H:%M"))
        if c.returncode:
            print("commit non riuscito:", (c.stderr or c.stdout).strip()[:300])
            return
        pu = git("push", "origin", "main")
        if pu.returncode:
            print("PUSH NON RIUSCITO:", (pu.stderr or pu.stdout).strip()[:400])
        else:
            print("pubblicato: https://putenjichain-a11y.github.io/radar-mercati/")
    else:
        print("nessuna variazione da pubblicare.")


if __name__ == "__main__":
    main()
